"""Step 2b (optional, needs DBX_PROFILE): Databricks and the Snowflake-managed table, before the exit.

Two ways in, both recorded as observed (an expected refusal is a finding, not a failure):

Catalog federation (Unity Catalog foreign catalog on Snowflake, Databricks SQL warehouse):
  a. foreign catalog with no storage credential: read
  b. add a long-lived storage credential (an IAM role with read AND write on the bucket)
     and an external location, recreate the catalog with them as its authorized path
  c. read again
  d. write: INSERT into the federated table
  The federation user has HORIZON_DEMO_RW_ROLE in Snowflake and the IAM role allows
  s3:PutObject, so neither Snowflake nor storage stands in the way of (d).

Open Iceberg client (Apache Iceberg REST catalog to Horizon, HORIZON_DEMO_RW's PAT, vended
credentials) on three classic clusters: Unity Catalog on (dedicated), on (standard, jars
allowlisted), off (no isolation; deprecated by Databricks). Each writes its own tagged rows.

Runs before step 3, so the baseline includes any rows Databricks wrote.
Usage: python -m migration.step2b_dbx_horizon
"""

from __future__ import annotations

import time

from migration import dbx
from migration.common import (
    DEMO_USERS, NETWORK_POLICY, aws_session, bucket_base, dbx_writer, env, horizon_uri, names, pats,
    read_state, run_sql, snowflake_admin, write_state,
)

RW_PAT_KEY = "horizon-rw-pat"
# Federation's write attempt (step d); never expected to land, removed if it does.
FED_TAG, FED_ID = "databricks federation via horizon", 8901


def connection_sql(key: dict) -> str:
    host = env("SNOWFLAKE_ACCOUNT_URL").split("://", 1)[-1].rstrip("/")
    n = names()
    return (f"CREATE CONNECTION IF NOT EXISTS {dbx.CONNECTION} TYPE snowflake OPTIONS ("
            f"host '{host}', port '443', sfWarehouse '{n.warehouse}', user '{key['user']}', "
            f"pem_private_key '{key['pem_private_key']}', sfRole '{DEMO_USERS['rw']['role']}')")


def foreign_catalog_variants(with_storage: bool) -> list[str]:
    """CREATE FOREIGN CATALOG statements to try in order. Catalog federation needs authorized paths
    (inside an external location) and a storage location for Databricks' own Iceberg metadata."""
    n = names()
    base = f"CREATE FOREIGN CATALOG {dbx.FOREIGN_CATALOG} USING CONNECTION {dbx.CONNECTION}"
    if not with_storage:
        return [f"{base} OPTIONS (database '{n.database}')"]
    bucket = env("S3_BUCKET")
    paths, meta = bucket_base(), f"s3://{bucket}/databricks-federation/"
    return [
        f"{base} MANAGED LOCATION '{meta}' OPTIONS (database '{n.database}', authorized_paths '{paths}')",
        f"{base} OPTIONS (database '{n.database}', authorized_paths '{paths}', storage_root '{meta}')",
    ]


def create_foreign_catalog(with_storage: bool) -> dict:
    dbx.attempt(f"DROP CATALOG IF EXISTS {dbx.FOREIGN_CATALOG} CASCADE")
    tried = []
    for stmt in foreign_catalog_variants(with_storage):
        r = dbx.attempt(stmt)
        tried.append({"statement": stmt, **r})
        if r["ok"]:
            return {"created": True, "statement": stmt, "tried": tried}
    return {"created": False, "tried": tried}


def fed_table() -> str:
    n = names()
    return f"{dbx.FOREIGN_CATALOG}.{n.schema.lower()}.{n.table.lower()}"


def table_format() -> str:
    """'Iceberg' = catalog federation (Databricks reads the files); 'Snowflake' = query federation (JDBC)."""
    r = dbx.attempt(f"DESCRIBE TABLE EXTENDED {fed_table()}")
    if not r["ok"]:
        return f"unknown ({r['error'][:120]})"
    for row in r["rows"]:
        if row and str(row[0]).strip().lower() in ("provider", "format", "type"):
            return f"{row[0]}={row[1]}"
    return "unknown"


def federation() -> dict:
    tag, start = FED_TAG, FED_ID
    out: dict = {"credential_type": "long-lived storage credential (IAM role), not catalog-vended"}
    print("  Databricks catalog federation to Horizon (SQL warehouse)")
    conn = dbx.attempt(connection_sql(read_state("dbx_fed_key.json")))
    if not conn["ok"] and "already exists" not in conn.get("error", ""):
        raise SystemExit(f"step 2b FAILED: could not create the Snowflake connection: {conn['error']}")

    cat = create_foreign_catalog(with_storage=False)
    out["a_no_storage_credential"] = {"catalog": cat, "read": dbx.attempt(f"SELECT COUNT(*) FROM {fed_table()}"),
                                      "table_format": table_format()}

    iam = aws_session().client("iam")
    role_arn = read_state("step0_setup.json")["dbx_storage_role_arn"]
    out["b_storage_credential"] = dbx.ensure_storage_credential(iam, role_arn, env("S3_BUCKET"))
    cat = create_foreign_catalog(with_storage=True)
    if not cat["created"]:
        raise SystemExit(f"step 2b FAILED: could not create the foreign catalog with authorized paths: {cat['tried'][-1]['error']}")
    out["b_storage_credential"]["catalog"] = cat
    out["c_read"] = {"read": dbx.attempt(f"SELECT COUNT(*) FROM {fed_table()}"), "table_format": table_format()}
    out["d_write"] = dbx.attempt(
        f"INSERT INTO {fed_table()} VALUES ({start}, TIMESTAMP_NTZ '2026-06-01 00:00:00', 'write', 0.50, '{tag}')")
    if out["d_write"]["ok"]:  # never expected; keep the table clean if it happens
        dbx.attempt(f"DELETE FROM {fed_table()} WHERE payload = '{tag}'")
    out["iam_allows_write"] = "s3:PutObject" in str(dbx.storage_policy(env("S3_BUCKET")))
    return out


def print_federation(f: dict) -> None:
    def line(label, r):
        return f"    {label:<34} {'OK ' + str(r.get('rows')) if r['ok'] else 'refused: ' + r['error'][:180]}"
    print(line("a) read, no storage credential", f["a_no_storage_credential"]["read"]))
    print(f"       table format: {f['a_no_storage_credential']['table_format']}: query federation. Databricks sends the "
          "SQL to Snowflake over JDBC and Snowflake's compute runs it; Databricks does not read the Iceberg table")
    print(f"    b) storage credential {f['b_storage_credential']['credential']} on {f['b_storage_credential']['url']} "
          f"(IAM role allows write: {f['iam_allows_write']})")
    print(line("c) read, with storage credential", f["c_read"]["read"]))
    print(f"       table format: {f['c_read']['table_format']}: catalog federation. Databricks reads the Iceberg files "
          "itself, with its own long-lived storage credential")
    print(line("d) write (INSERT)", f["d_write"]))


def allow_cluster_ip(cid: str) -> None:
    """The demo users' network policy allows one CIDR; add the clusters' egress IP for this step."""
    ip = dbx.egress_ip(cid)
    cidr = read_state("step0_setup.json")["allowed_cidr"]
    run_sql(snowflake_admin(), [f"ALTER NETWORK POLICY {NETWORK_POLICY} SET ALLOWED_IP_LIST = ('{cidr}', '{ip}/32')"])
    write_state("dbx_egress.json", {"ip": ip})
    time.sleep(30)  # network policy changes take a moment to apply


def main() -> None:
    if dbx.skip("step 2b"):
        return
    n = names()
    fed = federation()
    print_federation(fed)

    print("  Apache Iceberg REST client to Horizon on classic clusters (vended credentials)")
    dbx.put_secret(RW_PAT_KEY, pats()["rw"])
    conf = dbx.iceberg_conf("horizon", horizon_uri(), n.database, RW_PAT_KEY, f"session:role:{DEMO_USERS['rw']['role']}")
    clusters = dbx.run_cluster_probes(conf, f"horizon.{n.schema}.{n.table}", lambda m: dbx_writer(m, "horizon"),
                                      before_probe=allow_cluster_ip)
    dbx.print_cluster_results(clusters)
    writers = dbx.cluster_writes(clusters)

    result = {"federation": fed, "clusters": clusters, "writers": writers,
              "credential_types": {"federation": fed["credential_type"], "clusters": "catalog-vended (Horizon)"}}
    write_state("step2b_dbx_horizon.json", result)
    if not fed["c_read"]["read"]["ok"]:
        raise SystemExit("step 2b FAILED: federation could not read even with the storage credential; see state/step2b_dbx_horizon.json")
    print(f"step 2b complete: federation reads {'and writes' if fed['d_write']['ok'] else 'but does not write'}; "
          f"cluster writers: {', '.join(writers) or 'none'}")


if __name__ == "__main__":
    main()
