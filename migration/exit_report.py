"""Exit report: what leaving Horizon for Polaris cost, as measured by the earlier steps.

Assembled from state/ (no network) into state/exit_report.json, in the same shape as the
DBX UC -> OSS UC repo's report so the two exits compare line by line:

    table      same uuid? snapshots kept? oldest snapshot still readable? data files rewritten?
    freeze     how long writes were frozen (one small table: a measurement, not a projection)
    engines    read / write per engine and catalog, before and after, with the credential type
    grants     per user: source grants, privileges in Polaris, flattened from the role hierarchy,
               and what didn't carry over (with reasons)

Usage: python -m migration.exit_report   (run_all runs it at the end)
"""

from __future__ import annotations

from migration.common import has_state, read_state, write_state
from migration.grants import migration_report

# Both the source vendor's native path and Databricks federation use a standing, bucket-wide IAM
# role; open Iceberg clients get per-table, short-lived credentials from the catalog.
VENDED, STANDING = "catalog-vended (per table, short-lived)", "storage role (IAM, bucket-wide)"


def _rw(matrix: dict | None, key: str = "rw") -> dict:
    m = (matrix or {}).get(key, {})
    return {"reads": bool(m.get("reads")), "writes": bool(m.get("writes"))}


def engines(state: dict) -> list[dict]:
    rows = [
        {"engine": "local Spark (Apache Iceberg)", "phase": "before", "catalog": "Horizon",
         **_rw(state.get("baseline", {}).get("horizon_matrix")), "credentials": VENDED},
        {"engine": "Snowflake", "phase": "before", "catalog": "Horizon (native)",
         **_rw(state.get("baseline", {}).get("horizon_snowflake_matrix")), "credentials": STANDING + ", Snowflake's external volume"},
        {"engine": "local Spark (Apache Iceberg)", "phase": "after", "catalog": "Polaris",
         **_rw(state.get("step6", {}).get("polaris_matrix")), "credentials": VENDED},
        {"engine": "Snowflake", "phase": "after", "catalog": "Polaris (catalog-linked database)",
         **_rw(state.get("step7", {}).get("snowflake_matrix")), "credentials": VENDED},
    ]
    for phase, name, catalog in (("before", "step2b", "Horizon"), ("after", "step8", "Polaris")):
        s = state.get(name)
        if not s:
            continue
        fed = s.get("federation")
        if isinstance(fed, dict):
            a = fed["a_no_storage_credential"]["read"]["ok"]
            rows.append({"engine": "Databricks SQL (catalog federation)", "phase": phase, "catalog": catalog,
                         "reads": fed["c_read"]["read"]["ok"], "writes": fed["d_write"]["ok"], "credentials": STANDING,
                         "note": ("without a storage credential the read still returns rows, but by query federation: "
                                  "Snowflake runs the SQL over JDBC, Databricks doesn't read the Iceberg table") if a
                                 else "no read without a storage credential"})
        elif fed:
            rows.append({"engine": "Databricks SQL (catalog federation)", "phase": phase, "catalog": catalog,
                         "reads": False, "writes": False, "credentials": "n/a", "note": fed})
        for mode, r in s.get("clusters", {}).items():
            rows.append({"engine": f"Databricks classic compute ({mode})", "phase": phase, "catalog": catalog,
                         "reads": bool(r.get("reads")), "writes": bool(r.get("writes")), "credentials": VENDED,
                         **({} if r.get("result") == "ran" else {"note": f"not run: {r.get('reason', '')[:120]}"})})
    return rows


def build(state: dict) -> dict:
    base, s4, s5, s6 = (state.get(k, {}) for k in ("baseline", "step4", "step5", "step6"))
    old, new = base.get("identity", {}), s6.get("identity", {})
    table = {
        "same_uuid": bool(old) and old.get("table_uuid") == new.get("table_uuid"),
        "snapshots_before": len(old.get("snapshot_ids", [])),
        "snapshots_kept": len(set(old.get("snapshot_ids", [])) & set(new.get("snapshot_ids", []))),
        "oldest_snapshot_readable": s6.get("first_snapshot_rows") == 1000,
        "pre_exit_data_files": s6.get("pre_exit_data_files"),
        "data_files_rewritten": s6.get("data_files_rewritten"),
        "missing_files": len(s6.get("missing_files", [])),
    }
    freeze = {}
    if s4.get("frozen_at") and s5.get("unfrozen_at"):
        freeze = {"writes_frozen_seconds": round(s5["unfrozen_at"] - s4["frozen_at"]), "note": "one small table"}
    grants = migration_report(s4.get("grants", {})) if s4.get("grants") else {}
    return {"exit": "Snowflake Horizon -> Apache Polaris", "move": "register (metadata only)",
            "table": table, "freeze": freeze, "engines": engines(state), "grants": grants}


def load_state() -> dict:
    files = {"baseline": "baseline.json", "step2b": "step2b_dbx_horizon.json", "step4": "step4_register.json",
             "step5": "step5_cutover.json", "step6": "step6_polaris_demo.json", "step7": "step7_snowflake_via_polaris.json",
             "step8": "step8_dbx_polaris.json"}
    return {k: read_state(v) for k, v in files.items() if has_state(v)}


def print_report(r: dict) -> None:
    t = r["table"]
    print(f"\nExit report: {r['exit']} ({r['move']})")
    print(f"  table: same uuid {t['same_uuid']}, {t['snapshots_kept']}/{t['snapshots_before']} snapshots kept, "
          f"oldest snapshot readable {t['oldest_snapshot_readable']}, "
          f"{t['data_files_rewritten']} of {t['pre_exit_data_files']} data files rewritten, {t['missing_files']} missing")
    if r["freeze"]:
        print(f"  writes frozen: {r['freeze']['writes_frozen_seconds']}s ({r['freeze']['note']})")
    print("  engines:")
    for e in r["engines"]:
        note = f"  [{e['note']}]" if e.get("note") else ""
        print(f"    {e['phase']:<6} {e['engine']:<40} {e['catalog']:<34} read {'yes' if e['reads'] else 'no ':<3} "
              f"write {'yes' if e['writes'] else 'no ':<3} {e['credentials']}{note}")
    print("  grants:")
    for user, g in r["grants"].items():
        print(f"    {user:<5} {g['source_grants']} Snowflake grants ({g['source_grants_inherited']} inherited) -> "
              f"{g['target_privileges']} Polaris privileges ({g['flattened_privileges']} flattened)")
        for reason in g["not_carried_over"]:
            print(f"          not carried over: {reason}")


def main() -> None:
    report = build(load_state())
    write_state("exit_report.json", report)
    print_report(report)


if __name__ == "__main__":
    main()
