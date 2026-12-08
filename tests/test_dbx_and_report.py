"""Offline tests for the Databricks gate, writer accounting, cluster-probe parsing and the exit report."""

import pytest

import migration.common as common
from migration import dbx, exit_report
from migration.common import DBX_MODE_KEYS, WRITER_IDS, dbx_writer, expected_writers
from migration.run_all import select

pytestmark = pytest.mark.offline


def test_dbx_steps_skip_without_profile(monkeypatch, capsys):
    monkeypatch.delenv("DBX_PROFILE", raising=False)
    monkeypatch.setattr(common, "load_env", lambda: None)
    assert dbx.skip("step 2b") is True
    assert "skipped" in capsys.readouterr().out
    import migration.step2b_dbx_horizon as s2b
    import migration.step8_dbx_polaris as s8

    monkeypatch.setattr(dbx, "api", lambda *a, **k: pytest.fail("no Databricks call when DBX_PROFILE is unset"))
    s2b.main()
    s8.main()


def test_dbx_writer_ranges_are_disjoint_from_everything_else():
    spans = [(s, s + c - 1) for s, c in WRITER_IDS.values()]
    spans += [(s, s + c - 1) for m in DBX_MODE_KEYS for cat in ("horizon", "polaris") for _, s, c in [dbx_writer(m, cat)]]
    spans.sort()
    assert spans[0][0] > 3000 and all(a[1] < b[0] for a, b in zip(spans, spans[1:]))
    assert len({dbx_writer(m, "horizon")[0] for m in DBX_MODE_KEYS}) == 3


def test_expected_writers_add_post_exit_writers_to_the_baseline():
    base = {"writers": {"spark via horizon": 2700, "databricks uc-off via horizon": 10}}
    got = expected_writers(base, {"spark via polaris": 10}, {})
    assert got == {"spark via horizon": 2700, "databricks uc-off via horizon": 10, "spark via polaris": 10}


def test_probe_parsing_and_verdict():
    out = "noise\nSTEP catalogs: OK ['x']\nSTEP read: OK 5\nSTEP delete: OK ok\nSTEP insert: FAIL AnalysisException: nope\nSTEP read-after: OK 0"
    steps = dbx.parse_steps(out)
    assert dbx.outcome(steps) == {"reads": True, "writes": False}
    assert dbx.parse_steps("")["probe"].startswith("FAIL")
    ran = {"uc-off": {"result": "ran", "tag": "t", "writes": True, "steps": {"read-after": "OK 10"}},
           "uc-on": {"result": "ran", "tag": "u", "writes": False, "steps": {}}}
    assert dbx.cluster_writes(ran) == {"t": 10}


def test_storage_policy_allows_write():
    doc = dbx.storage_policy("b")
    assert "s3:PutObject" in doc["Statement"][0]["Action"]


def test_run_all_selects_lettered_steps():
    assert select("2", "3") == ["2", "2b", "3"]
    assert select("7", "8") == ["7", "8"]
    with pytest.raises(SystemExit):
        select("9", "9")


def test_exit_report_from_state():
    ident = {"table_uuid": "u1", "snapshot_ids": [1, 2, 3]}
    state = {
        "baseline": {"identity": ident, "horizon_matrix": {"rw": {"reads": True, "writes": True}},
                     "horizon_snowflake_matrix": {"rw": {"reads": True, "writes": True}}},
        "step4": {"frozen_at": 100.0, "grants": {"ro": {"snowflake": [{"via": ["R"]}], "polaris": [{}], "flattened": [{}],
                                                        "unmapped": [{"reason": "role grant"}]}}},
        "step5": {"unfrozen_at": 160.0},
        "step6": {"identity": {"table_uuid": "u1", "snapshot_ids": [1, 2, 3, 4]}, "first_snapshot_rows": 1000,
                  "pre_exit_data_files": 7, "data_files_rewritten": 0, "missing_files": [],
                  "polaris_matrix": {"rw": {"reads": True, "writes": True}}},
        "step7": {"snowflake_matrix": {"rw": {"reads": True, "writes": True}}},
        "step2b": {"federation": {"a_no_storage_credential": {"read": {"ok": False}}, "c_read": {"read": {"ok": True}},
                                  "d_write": {"ok": False}},
                   "clusters": {"uc-on": {"result": "ran", "reads": False, "writes": False},
                                "uc-off": {"result": "ran", "reads": True, "writes": True}}},
    }
    r = exit_report.build(state)
    assert r["table"]["same_uuid"] and r["table"]["snapshots_kept"] == 3 and r["table"]["data_files_rewritten"] == 0
    assert r["freeze"]["writes_frozen_seconds"] == 60
    fed = next(e for e in r["engines"] if "federation" in e["engine"])
    assert fed["reads"] and not fed["writes"] and "bucket-wide" in fed["credentials"]
    assert r["grants"]["ro"]["flattened_privileges"] == 1
