"""Run the steps in order. Step 1 (ECS deploy) is a shell script and runs separately.

    python -m migration.run_all                 # steps 2-8 (2b and 8 skip themselves without DBX_PROFILE)
    python -m migration.run_all --from 4 --to 5
"""

from __future__ import annotations

import argparse
import importlib

STEPS = {
    "2": "migration.step2_create_write",
    "2b": "migration.step2b_dbx_horizon",  # optional: Databricks before the exit
    "3": "migration.step3_horizon_demo",
    "4": "migration.step4_register",
    "5": "migration.step5_cutover",
    "6": "migration.step6_polaris_demo",
    "7": "migration.step7_snowflake_via_polaris",
    "8": "migration.step8_dbx_polaris",  # optional: Databricks after the exit
}
ORDER = list(STEPS)


def select(start: str, end: str) -> list[str]:
    for s in (start, end):
        if s not in STEPS:
            raise SystemExit(f"unknown step {s!r}; steps are {', '.join(ORDER)}")
    return ORDER[ORDER.index(start): ORDER.index(end) + 1]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--from", dest="start", default="2")
    p.add_argument("--to", dest="end", default="8")
    args = p.parse_args()
    for num in select(args.start, args.end):
        print(f"\n===== step {num}: {STEPS[num].split('.')[-1]} =====")
        importlib.import_module(STEPS[num]).main()
    from migration import exit_report

    exit_report.main()


if __name__ == "__main__":
    main()
