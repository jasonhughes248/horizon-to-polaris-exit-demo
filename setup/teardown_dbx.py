"""Remove what the optional Databricks steps created (only when DBX_PROFILE is set).

Leftover demo clusters, the foreign catalog and Snowflake connection, the external location
and storage credential, the secret scope, and (if a run was interrupted) the Maven allowlist
is put back as it was. Found by name, so it works after a reset.
Usage: python -m setup.teardown_dbx
"""

from __future__ import annotations

from migration import dbx


def main() -> None:
    if not dbx.enabled():
        print("Databricks: DBX_PROFILE not set, nothing to remove")
        return
    for cid in dbx.leftover_clusters():
        dbx.remove_cluster(cid)
        print(f"  dbx> deleted cluster {cid}")
    for what, path in (
        ("foreign catalog", f"/api/2.1/unity-catalog/catalogs/{dbx.FOREIGN_CATALOG}?force=true"),
        ("connection", f"/api/2.1/unity-catalog/connections/{dbx.CONNECTION}"),
        ("external location", f"/api/2.1/unity-catalog/external-locations/{dbx.LOC}?force=true"),
        ("storage credential", f"/api/2.1/unity-catalog/storage-credentials/{dbx.CRED}?force=true"),
    ):
        if dbx.api("delete", path, ok_missing=True) is not None:
            print(f"  dbx> deleted {what}")
    if dbx.api("post", "/api/2.0/secrets/scopes/delete", {"scope": dbx.SCOPE}, ok_missing=True) is not None:
        print(f"  dbx> deleted secret scope {dbx.SCOPE}")
    try:
        dbx.restore_allowlist()
        dbx.revoke_manage_allowlist()
    except dbx.DbxError as exc:
        print(f"  dbx> allowlist / MANAGE ALLOWLIST not restored ({exc}); see state/dbx_allowlist*.json")


if __name__ == "__main__":
    main()
