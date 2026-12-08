"""Step 5: cut Snowflake off from the files without losing them.

  1. Deny Snowflake's IAM role all access to the bucket
  2. Wait until the deny is in effect: SYSTEM$VERIFY_EXTERNAL_VOLUME must fail
  3. Only then DROP ICEBERG TABLE in Snowflake (removes it from Horizon)
  4. End step 4's write freeze: re-enable HORIZON_DEMO_RW, who now writes through Polaris

Order matters: Snowflake deletes files of a dropped table it considers its own (after the
retention period). Denying first means there is no moment at which the table is dropped
and Snowflake can still reach the files. If the DROP is refused after the deny, nothing is
lost: the table still exists in Snowflake and the step reports how to undo the deny.

Usage: python -m migration.step5_cutover
"""

from __future__ import annotations

import json
import time

from migration.common import DEMO_USERS, PAT_NAME, aws_session, env, names, read_state, run_sql, snowflake_admin, write_state

DENY_POLICY = "horizon-exit-demo-deny"


def deny_document(bucket: str) -> dict:
    return {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Deny", "Action": "s3:*", "Resource": [f"arn:aws:s3:::{bucket}", f"arn:aws:s3:::{bucket}/*"]}
        ],
    }


def wait_until_denied(conn, volume: str) -> dict:
    """Poll Snowflake's own storage check until it fails. IAM is eventually consistent."""
    verify: dict = {}
    for _ in range(12):
        time.sleep(10)
        verify = json.loads(run_sql(conn, [f"SELECT SYSTEM$VERIFY_EXTERNAL_VOLUME('{volume}')"])[0][0][0])
        if not verify.get("success"):
            return verify
    return verify


def deny_databricks(iam) -> dict | None:
    """If step 0 created Databricks' storage role (optional), deny it too, before the DROP.

    That role is a standing credential with write access to the bucket: left alone, Databricks
    could still change files Polaris now owns. Waits until Databricks' own validation fails.
    """
    from migration import dbx

    try:
        iam.get_role(RoleName=dbx.STORAGE_ROLE)
    except iam.exceptions.NoSuchEntityException:
        return None
    iam.put_role_policy(RoleName=dbx.STORAGE_ROLE, PolicyName=DENY_POLICY, PolicyDocument=json.dumps(deny_document(env("S3_BUCKET"))))
    print(f"  aws> deny policy {DENY_POLICY} on {dbx.STORAGE_ROLE} (Databricks' long-lived credential)")
    if not dbx.enabled() or dbx.api("get", f"/api/2.1/unity-catalog/storage-credentials/{dbx.CRED}", ok_missing=True) is None:
        time.sleep(30)  # no credential in Databricks to check; give IAM a moment
        return {"role": dbx.STORAGE_ROLE, "checked_by": "none (no Databricks credential)"}
    # Once the external location exists, Databricks validates through it (a bare overlapping URL is refused).
    has_loc = dbx.api("get", f"/api/2.1/unity-catalog/external-locations/{dbx.LOC}", ok_missing=True) is not None
    body = {"storage_credential_name": dbx.CRED,
            **({"external_location_name": dbx.LOC} if has_loc else {"url": f"s3://{env('S3_BUCKET')}/"})}
    for _ in range(18):
        time.sleep(10)
        r = dbx.api("post", "/api/2.1/unity-catalog/validate-storage-credentials", body)
        results = {x["operation"]: x.get("result") for x in r.get("results", []) if x.get("operation")}
        if results.get("READ") == "FAIL" or results.get("LIST") == "FAIL":
            print("  Databricks' storage credential check now fails: deny is in effect")
            return {"role": dbx.STORAGE_ROLE, "checked_by": "Databricks validate-storage-credentials", "results": results}
    raise SystemExit("step 5 FAILED: Databricks can still reach the bucket after the deny; table NOT dropped.")


def main() -> None:
    n = names()
    role_name = env("SNOWFLAKE_EXTVOL_ROLE_NAME", "horizon-to-polaris-exit-snowflake")
    if env("ECS_TASK_ROLE_ARN").rsplit("/", 1)[-1] == role_name:
        raise SystemExit("refusing: Snowflake's role and Polaris's task role are the same")

    iam = aws_session().client("iam")
    iam.put_role_policy(RoleName=role_name, PolicyName=DENY_POLICY, PolicyDocument=json.dumps(deny_document(env("S3_BUCKET"))))
    revoked_at = time.time()
    print(f"  aws> deny policy {DENY_POLICY} on {role_name}")

    conn = snowflake_admin()
    verify = wait_until_denied(conn, n.external_volume)
    if verify.get("success"):
        raise SystemExit(
            "step 5 FAILED: Snowflake can still reach the bucket after the deny; table NOT dropped. "
            "Check the policy on the role, then rerun step 5."
        )
    print("  Snowflake's storage check now fails: deny is in effect")
    dbx_denied = deny_databricks(iam)

    try:
        run_sql(conn, [f"DROP ICEBERG TABLE IF EXISTS {n.fqn}"])
    except Exception as exc:  # noqa: BLE001 - report any refusal with recovery instructions
        raise SystemExit(
            f"step 5 FAILED: DROP refused after the deny ({str(exc).splitlines()[0]}). The table still "
            f"exists in Snowflake. To undo the deny: aws iam delete-role-policy --role-name {role_name} "
            f"--policy-name {DENY_POLICY}"
        ) from None
    dropped_at = time.time()

    # Written only after the DROP succeeds: step 4 and recovery treat this file as "cut over".
    write_state("step5_cutover.json", {"revoked_at": revoked_at, "dropped_at": dropped_at, "verify_after_revoke": verify,
                                       "databricks_denied": dbx_denied})
    # Horizon no longer has the table, so the freeze is over; writes now go through Polaris.
    # Disabling a user also disables its PATs, and re-enabling the user does not restore them.
    rw_user = DEMO_USERS["rw"]["user"]
    run_sql(conn, [f"ALTER USER {rw_user} SET DISABLED = FALSE",
                   f"ALTER USER {rw_user} MODIFY PROGRAMMATIC ACCESS TOKEN {PAT_NAME} SET DISABLED = FALSE"])
    write_state("step5_cutover.json", {**read_state("step5_cutover.json"), "unfrozen_at": time.time()})
    print(f"step 5 complete: Snowflake denied bucket access, then table dropped ({dropped_at - revoked_at:.0f}s later)")


if __name__ == "__main__":
    main()
