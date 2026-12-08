"""Optional Databricks engine: clients, clusters, the storage credential, and the probe.

Everything here runs only when DBX_PROFILE is set in .env. Admin work goes through that
Databricks CLI profile, so the repo never holds a Databricks admin token.

Two ways Databricks can reach a Snowflake-managed Iceberg table:

  catalog federation  Unity Catalog asks Snowflake (JDBC, key-pair user) for the metadata
                      location, then reads the files with its own long-lived storage
                      credential. Federated catalogs are read-only in Databricks.
  open Iceberg client Spark on a classic cluster with Apache Iceberg's REST catalog,
                      authenticating to Horizon (PAT) or Polaris (principal), using the
                      catalog's vended, short-lived credentials.

The open-client probe runs on three classic single-node clusters, one per access mode:

  uc-on      dedicated (SINGLE_USER), Unity Catalog attached
  uc-on-std  standard (USER_ISOLATION), Unity Catalog attached; the Iceberg jars must be on
             the metastore's Maven allowlist (added for the run, then restored)
  uc-off     no isolation (NONE), Unity Catalog not attached. Databricks has deprecated this
             mode: workspaces created after 2026-09-30 don't have it.
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from functools import lru_cache

from migration.common import STATE_DIR, env, has_state, read_state, write_state

PREFIX = "horizon-to-polaris-exit"
DBR = "17.3.x-scala2.13"
# Databricks' Unity Catalog master role for AWS (from Databricks' storage credential docs).
UC_MASTER_ROLE = "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
STORAGE_ROLE = f"{PREFIX}-databricks"  # the long-lived credential; created only when DBX_PROFILE is set
CRED, LOC = "horizon_exit_demo_cred", "horizon_exit_demo_loc"
CONNECTION, FOREIGN_CATALOG = "horizon_exit_demo_sf", "horizon_exit_demo_fed"
SCOPE = PREFIX  # Databricks secret scope for the probe's catalog credential
MODES = (("uc-on", "SINGLE_USER"), ("uc-on-std", "USER_ISOLATION"), ("uc-off", "NONE"))
ALLOWLIST = "/api/2.1/unity-catalog/artifact-allowlists/LIBRARY_MAVEN"


class DbxError(RuntimeError):
    """A Databricks call failed; the message is the server's short error text."""


def enabled() -> bool:
    try:
        env("DBX_PROFILE")
        return True
    except RuntimeError:
        return False


def skip(step: str) -> bool:
    """True (and says so) when Databricks is not configured; every Databricks step starts with this."""
    if enabled():
        return False
    print(f"{step} skipped: DBX_PROFILE is not set (Databricks is optional; see README)")
    return True


def profile() -> str:
    return env("DBX_PROFILE")


@lru_cache(maxsize=None)
def host() -> str:
    import configparser
    from pathlib import Path

    cfg = configparser.ConfigParser()
    cfg.read(os.environ.get("DATABRICKS_CONFIG_FILE") or Path.home() / ".databrickscfg")
    if profile() not in cfg or "host" not in cfg[profile()]:
        raise DbxError(f"no Databricks CLI profile {profile()!r} (run `databricks auth login --profile {profile()}`)")
    return cfg[profile()]["host"].rstrip("/")


def api(method: str, path: str, body: dict | None = None, ok_missing: bool = False):
    """REST call as the CLI profile's user. Returns parsed JSON ({} for empty, None if missing and ok_missing)."""
    cmd = ["databricks", "api", method, path, "-p", profile()]
    if body is not None:
        cmd += ["--json", json.dumps(body)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    if out.returncode != 0:
        msg = out.stderr.strip().splitlines()[0] if out.stderr.strip() else f"exit {out.returncode}"
        if ok_missing and ("does not exist" in msg or "not found" in msg.lower() or "NOT_FOUND" in msg):
            return None
        raise DbxError(f"{method.upper()} {path}: {msg[:400]}")
    return json.loads(out.stdout) if out.stdout.strip() else {}


def me() -> str:
    return api("get", "/api/2.0/preview/scim/v2/Me")["userName"]


# ── Secrets ──────────────────────────────────────────────────────────────────


def put_secret(key: str, value: str) -> None:
    scopes = [s["name"] for s in api("get", "/api/2.0/secrets/scopes/list").get("scopes", [])]
    if SCOPE not in scopes:
        api("post", "/api/2.0/secrets/scopes/create", {"scope": SCOPE})
    api("post", "/api/2.0/secrets/put", {"scope": SCOPE, "key": key, "string_value": value})


# ── Maven allowlist (standard access mode) ───────────────────────────────────


def jars() -> list[str]:
    v = env("ICEBERG_VERSION", "1.12.0")
    return [f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{v}", f"org.apache.iceberg:iceberg-aws-bundle:{v}"]


def _metastore_permissions_path() -> str:
    ms = api("get", "/api/2.1/unity-catalog/current-metastore-assignment")["metastore_id"]
    return f"/api/2.1/unity-catalog/permissions/metastore/{ms}"


def ensure_manage_allowlist() -> str | None:
    """Give the profile's own user MANAGE ALLOWLIST on the metastore if it lacks it.

    Works only for a metastore admin (who can grant it). Records the grant in
    state/dbx_allowlist_grant.json so revoke_manage_allowlist() takes back exactly what was
    added and nothing that was already there. Returns None, or why it couldn't.
    """
    try:
        api("get", ALLOWLIST)
        return None  # already allowed
    except DbxError as exc:
        if "MANAGE ALLOWLIST" not in str(exc).upper().replace("_", " "):
            return str(exc)
    user = me()
    try:
        api("patch", _metastore_permissions_path(), {"changes": [{"principal": user, "add": ["MANAGE_ALLOWLIST"]}]})
    except DbxError as exc:
        return f"needs MANAGE ALLOWLIST and {user} can't grant it ({exc})"
    write_state("dbx_allowlist_grant.json", {"principal": user})
    print(f"  dbx> granted MANAGE ALLOWLIST to {user} for this run (revoked when the step ends)")
    return None


def revoke_manage_allowlist() -> None:
    if not has_state("dbx_allowlist_grant.json"):
        return
    user = read_state("dbx_allowlist_grant.json")["principal"]
    api("patch", _metastore_permissions_path(), {"changes": [{"principal": user, "remove": ["MANAGE_ALLOWLIST"]}]})
    (STATE_DIR / "dbx_allowlist_grant.json").unlink()
    print(f"  dbx> revoked MANAGE ALLOWLIST from {user}")


def allow_jars() -> str | None:
    """Add the Iceberg jars to the metastore allowlist. Returns None, or why it couldn't.

    The allowlist before the change is kept in state/dbx_allowlist.json (first run only),
    so restore_allowlist() puts back exactly what was there. Needs MANAGE ALLOWLIST, which a
    metastore admin gets for the run (ensure_manage_allowlist).
    """
    why = ensure_manage_allowlist()
    if why:
        return why
    try:
        current = api("get", ALLOWLIST).get("artifact_matchers", []) or []
    except DbxError as exc:
        return str(exc)
    if not has_state("dbx_allowlist.json"):
        write_state("dbx_allowlist.json", {"before": current})
    have = {m["artifact"] for m in current}
    add = [{"artifact": j, "match_type": "PREFIX_MATCH"} for j in jars() if j not in have]
    if add:
        api("put", ALLOWLIST, {"artifact_matchers": current + add})
        print(f"  dbx> allowlisted {', '.join(a['artifact'] for a in add)} (restored when the step ends)")
    return None


def restore_allowlist() -> None:
    if not has_state("dbx_allowlist.json"):
        return
    before = read_state("dbx_allowlist.json")["before"]
    api("put", ALLOWLIST, {"artifact_matchers": before})
    (STATE_DIR / "dbx_allowlist.json").unlink()
    print(f"  dbx> allowlist restored ({len(before)} entries)")


# ── Classic clusters ─────────────────────────────────────────────────────────


def create_cluster(key: str, mode: str, spark_conf: dict) -> str:
    spec = {
        "cluster_name": f"{PREFIX}-{key}", "spark_version": DBR, "node_type_id": env("DBX_NODE_TYPE", "m5d.large"),
        "num_workers": 0, "autotermination_minutes": 30, "data_security_mode": mode,
        "spark_conf": {**spark_conf, "spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*]"},
        "custom_tags": {"ResourceClass": "SingleNode", "project": PREFIX},
    }
    if mode == "SINGLE_USER":
        spec["single_user_name"] = me()
    return api("post", "/api/2.1/clusters/create", spec)["cluster_id"]


def wait_running(cid: str) -> str | None:
    """Wait for the cluster and install the Iceberg jars. Returns None, or why it can't run the probe."""
    while (c := api("get", f"/api/2.1/clusters/get?cluster_id={cid}"))["state"] in ("PENDING", "RESTARTING", "RESIZING"):
        time.sleep(15)
    if c["state"] != "RUNNING":
        return f"cluster {c['state']}: {c.get('state_message', '')[:300]}"
    api("post", "/api/2.0/libraries/install", {"cluster_id": cid, "libraries": [{"maven": {"coordinates": j}} for j in jars()]})
    while True:
        libs = api("get", f"/api/2.0/libraries/cluster-status?cluster_id={cid}").get("library_statuses", [])
        states = {lib["status"] for lib in libs}
        if states and not states & {"PENDING", "RESOLVING", "INSTALLING"}:
            if states != {"INSTALLED"}:
                return "libraries: " + "; ".join(f"{lib['status']} {(lib.get('messages') or [''])[0][:200]}" for lib in libs)
            return None
        time.sleep(10)


def remove_cluster(cid: str) -> None:
    api("post", "/api/2.1/clusters/permanent-delete", {"cluster_id": cid}, ok_missing=True)


def leftover_clusters() -> list[str]:
    clusters = api("get", "/api/2.1/clusters/list").get("clusters", []) or []
    return [c["cluster_id"] for c in clusters if c.get("cluster_name", "").startswith(PREFIX)]


def run_python(cid: str, code: str, timeout_s: int = 1200) -> str:
    """Run Python on a running cluster (1.2 command API); returns its printed output or error."""
    ctx = api("post", "/api/1.2/contexts/create", {"clusterId": cid, "language": "python"})["id"]
    try:
        cmd = api("post", "/api/1.2/commands/execute", {"clusterId": cid, "contextId": ctx, "language": "python", "command": code})["id"]
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            r = api("get", f"/api/1.2/commands/status?clusterId={cid}&contextId={ctx}&commandId={cmd}")
            if r["status"] in ("Finished", "Error", "Cancelled"):
                res = r.get("results") or {}
                return str(res.get("data") or res.get("summary") or res.get("cause") or "")
            time.sleep(5)
        raise DbxError(f"command on {cid} did not finish in {timeout_s}s")
    finally:
        api("post", "/api/1.2/contexts/destroy", {"clusterId": cid, "contextId": ctx})


EGRESS = 'import urllib.request; print("EGRESS " + urllib.request.urlopen("https://checkip.amazonaws.com", timeout=20).read().decode().strip())'


def egress_ip(cid: str) -> str:
    out = run_python(cid, EGRESS)
    for line in out.splitlines():
        if line.startswith("EGRESS "):
            return line.split(" ", 1)[1]
    raise DbxError(f"could not read the cluster's public IP: {out[:300]}")


# The same probe on every cluster and catalog: see the catalogs, read, then a tagged
# delete-then-insert (so reruns don't add duplicates), then count the tagged rows.
PROBE = r'''
T, TAG, START, N = {table!r}, {tag!r}, {start}, {count}
def step(name, fn):
    try:
        print(f"STEP {{name}}: OK {{fn()}}")
    except Exception as e:
        msg = " | ".join(l.strip() for l in str(e).splitlines() if l.strip() and not l.strip().startswith("at "))
        print(f"STEP {{name}}: FAIL {{type(e).__name__}}: {{msg[:500]}}")
step("catalogs", lambda: sorted(r[0] for r in spark.sql("SHOW CATALOGS").collect()))
step("read", lambda: spark.sql(f"SELECT COUNT(*) FROM {{T}}").collect()[0][0])
step("delete", lambda: spark.sql(f"DELETE FROM {{T}} WHERE payload = '{{TAG}}'").collect() or "ok")
step("insert", lambda: spark.sql(f"""INSERT INTO {{T}} SELECT id, TIMESTAMP_NTZ '2026-06-01 00:00:00', 'write',
    CAST(id % 100 AS DECIMAL(10,2)) + 0.50, '{{TAG}}' FROM range({{START}}, {{START + N}}) t(id)""").collect() or "ok")
step("read-after", lambda: spark.sql(f"SELECT COUNT(*) FROM {{T}} WHERE payload = '{{TAG}}'").collect()[0][0])
'''


def parse_steps(output: str) -> dict:
    steps = {}
    for line in output.splitlines():
        if line.startswith("STEP ") and ": " in line:
            name, rest = line[5:].split(": ", 1)
            steps[name] = rest
    if not steps:
        steps["probe"] = f"FAIL no output: {output[:400]}"
    return steps


def outcome(steps: dict) -> dict:
    """Read/write verdict from a probe's steps."""
    ok = lambda k: steps.get(k, "").startswith("OK")  # noqa: E731
    return {"reads": ok("read"), "writes": ok("insert") and ok("read-after")}


def iceberg_conf(catalog: str, uri: str, warehouse: str, secret_key: str, scope: str | None) -> dict:
    """Apache Iceberg REST catalog conf for a cluster; the credential comes from the secret scope."""
    p = f"spark.sql.catalog.{catalog}"
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        p: "org.apache.iceberg.spark.SparkCatalog", f"{p}.type": "rest", f"{p}.uri": uri, f"{p}.warehouse": warehouse,
        f"{p}.rest.auth.type": "oauth2", f"{p}.oauth2-server-uri": f"{uri}/v1/oauth/tokens",
        f"{p}.credential": f"{{{{secrets/{SCOPE}/{secret_key}}}}}",
        f"{p}.header.X-Iceberg-Access-Delegation": "vended-credentials",
        f"{p}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO", f"{p}.client.region": env("AWS_REGION", "us-west-2"),
        f"{p}.cache-enabled": "false",
    }
    if scope:
        conf[f"{p}.scope"] = scope
    return conf


def run_cluster_probes(spark_conf: dict, table: str, writer, before_probe=None) -> dict:
    """Create one cluster per access mode, probe each, always delete them. Returns per-mode results.

    writer(mode_key) -> (tag, first id, count): each mode writes its own tagged rows.
    before_probe(cluster_id) runs once on the first running cluster (used to allow its egress IP).
    """
    results: dict = {}
    created: list[tuple[str, str]] = []
    try:
        for key, mode in MODES:
            if mode == "USER_ISOLATION":
                why = allow_jars()
                if why:
                    results[key] = {"result": "not run", "reason": f"allowlist: {why}"}
                    continue
            try:
                created.append((key, create_cluster(key, mode, spark_conf)))
            except DbxError as exc:
                results[key] = {"result": "not run", "reason": str(exc)}
        print(f"  dbx> starting {len(created)} clusters and installing Iceberg (about 10 minutes)")
        hook_done = before_probe is None
        for key, cid in created:
            why = wait_running(cid)
            if why:
                results[key] = {"result": "not run", "reason": why}
                continue
            if not hook_done:
                before_probe(cid)
                hook_done = True
            tag, start, count = writer(key)
            steps = parse_steps(run_python(cid, PROBE.format(table=table, tag=tag, start=start, count=count)))
            results[key] = {"result": "ran", "tag": tag, "steps": steps, **outcome(steps)}
    finally:
        for _, cid in created:
            remove_cluster(cid)
        if created:
            print("  dbx> clusters terminated and deleted")
        if any(m == "USER_ISOLATION" for _, m in MODES):
            try:
                restore_allowlist()
                revoke_manage_allowlist()
            except DbxError as exc:
                print(f"  dbx> could not restore the allowlist or revoke MANAGE ALLOWLIST ({exc}); "
                      "state/dbx_allowlist*.json has what to undo (teardown retries)")
    return results


def cluster_writes(results: dict) -> dict:
    """{tag: rows} for every mode whose tagged write landed (read back by the probe itself)."""
    out = {}
    for r in results.values():
        if r.get("writes"):
            out[r["tag"]] = int(r["steps"]["read-after"].split(" ", 1)[1])
    return out


def print_cluster_results(results: dict) -> None:
    for key, _ in MODES:
        r = results.get(key, {})
        if r.get("result") != "ran":
            print(f"  {key:<10} not run: {r.get('reason', '')[:200]}")
            continue
        print(f"  {key:<10} reads {'yes' if r['reads'] else 'no '}  writes {'yes' if r['writes'] else 'no'}")
        for name, rest in r["steps"].items():
            if rest.startswith("FAIL"):
                print(f"      {name}: {rest[:220]}")


# ── SQL warehouse (catalog federation runs here, as the CLI profile's user) ──


def sql(statement: str) -> list[list]:
    """One statement on DBX_WAREHOUSE_ID; raises DbxError with the server's message on failure."""
    r = api("post", "/api/2.0/sql/statements", {"warehouse_id": env("DBX_WAREHOUSE_ID"), "statement": statement, "wait_timeout": "50s"})
    while r.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        time.sleep(3)
        r = api("get", f"/api/2.0/sql/statements/{r['statement_id']}")
    status = r.get("status", {})
    if status.get("state") != "SUCCEEDED":
        raise DbxError((status.get("error") or {}).get("message", json.dumps(status))[:1500])
    return r.get("result", {}).get("data_array", []) or []


def attempt(statement: str) -> dict:
    """Run a statement and record the outcome instead of raising."""
    try:
        return {"ok": True, "rows": sql(statement)}
    except DbxError as exc:
        return {"ok": False, "error": " ".join(str(exc).split())[:700]}


# ── Long-lived storage credential (catalog federation) ───────────────────────


def _trust(principals, external_id: str) -> str:
    return json.dumps({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"AWS": principals}, "Action": "sts:AssumeRole",
        "Condition": {"StringEquals": {"sts:ExternalId": external_id}}}]})


def storage_policy(bucket: str, role_arn: str | None = None) -> dict:
    """Read AND write on the demo bucket: the credential itself would allow Databricks to write."""
    stmts = [
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:GetObjectVersion", "s3:PutObject", "s3:DeleteObject"],
         "Resource": f"arn:aws:s3:::{bucket}/*"},
        {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": f"arn:aws:s3:::{bucket}"},
    ]
    if role_arn:
        stmts.append({"Effect": "Allow", "Action": "sts:AssumeRole", "Resource": role_arn})
    return {"Version": "2012-10-17", "Statement": stmts}


def ensure_storage_role(iam, bucket: str) -> str:
    """The IAM role behind Databricks' storage credential (step 0, only when DBX_PROFILE is set)."""
    try:
        arn = iam.get_role(RoleName=STORAGE_ROLE)["Role"]["Arn"]
    except iam.exceptions.NoSuchEntityException:
        # Fresh path per run: a recreated role gets a new ARN (cached credentials keyed on ARN).
        arn = iam.create_role(RoleName=STORAGE_ROLE, Path=f"/{PREFIX}/run-{int(time.time())}/",
                              AssumeRolePolicyDocument=_trust(UC_MASTER_ROLE, "pending"),
                              Tags=[{"Key": "project", "Value": PREFIX}])["Role"]["Arn"]
        print(f"  aws> create role {STORAGE_ROLE} (Databricks storage credential; trust set in step 2b)")
    iam.put_role_policy(RoleName=STORAGE_ROLE, PolicyName="s3-access",
                        PolicyDocument=json.dumps(storage_policy(bucket)))
    try:
        iam.delete_role_policy(RoleName=STORAGE_ROLE, PolicyName="horizon-exit-demo-deny")
        print(f"  aws> removed leftover horizon-exit-demo-deny policy from {STORAGE_ROLE}")
    except iam.exceptions.NoSuchEntityException:
        pass
    return arn


def ensure_storage_credential(iam, role_arn: str, bucket: str, timeout_s: int = 900) -> dict:
    """Storage credential + external location over the demo bucket; waits until Databricks can use it."""
    url = f"s3://{bucket}/"
    cred = api("get", f"/api/2.1/unity-catalog/storage-credentials/{CRED}", ok_missing=True)
    if cred is None:
        cred = api("post", "/api/2.1/unity-catalog/storage-credentials",
                   {"name": CRED, "aws_iam_role": {"role_arn": role_arn}, "skip_validation": True})
        print(f"  dbx> storage credential {CRED} -> {role_arn.rsplit('/', 1)[-1]}")
    ext_id = cred["aws_iam_role"]["external_id"]
    iam.update_assume_role_policy(RoleName=STORAGE_ROLE, PolicyDocument=_trust([UC_MASTER_ROLE, role_arn], ext_id))
    iam.put_role_policy(RoleName=STORAGE_ROLE, PolicyName="s3-access",
                        PolicyDocument=json.dumps(storage_policy(bucket, role_arn)))
    has_loc = api("get", f"/api/2.1/unity-catalog/external-locations/{LOC}", ok_missing=True) is not None
    body = {"storage_credential_name": CRED, **({"external_location_name": LOC} if has_loc else {"url": url})}
    deadline = time.time() + timeout_s
    while True:  # IAM trust changes on a new role can take minutes to reach STS
        r = api("post", "/api/2.1/unity-catalog/validate-storage-credentials", body)
        failed = [x for x in r.get("results", []) if x.get("result") == "FAIL" and x.get("operation") in ("READ", "LIST", "WRITE")]
        if not failed:
            break
        if time.time() > deadline:
            raise DbxError(f"storage credential {CRED} does not validate: {failed[0].get('message', failed[0])}")
        time.sleep(15)
    if api("get", f"/api/2.1/unity-catalog/external-locations/{LOC}", ok_missing=True) is None:
        api("post", "/api/2.1/unity-catalog/external-locations", {"name": LOC, "url": url, "credential_name": CRED})
        print(f"  dbx> external location {LOC} -> {url}")
    validated = {x["operation"]: x.get("result") for x in r.get("results", []) if x.get("operation")}
    return {"credential": CRED, "location": LOC, "url": url, "role_arn": role_arn, "validated": validated}
