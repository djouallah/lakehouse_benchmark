""".github/scripts/capability/harness.py: the verdict of a read made with the files gone."""

import importlib.util
from pathlib import Path
from unittest.mock import Mock

import pytest

_ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = _ROOT / ".github" / "scripts" / "capability" / "harness.py"
_spec = importlib.util.spec_from_file_location("harness", _SCRIPT)
harness = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(harness)


def _fails():
    raise FileNotFoundError("data file is gone")


def test_geography_preflight_is_opt_in_and_skips_generic_create(monkeypatch):
    probes = [("session", "", "session"), ("create", "", "create_table")]
    monkeypatch.delenv("CAPABILITY_PROBES", raising=False)
    assert harness.geography_probes(probes) == probes
    monkeypatch.setenv("CAPABILITY_PROBES", "read_geography")
    assert [k for _, _, k in harness.geography_probes(probes) if harness.wanted(k)] == [
        "session",
        "read_geography",
    ]


def test_geography_preflight_purges_only_after_successful_create(monkeypatch):
    monkeypatch.setattr("bench.auth.onelake_token", lambda: "test")
    probe = Mock(ns="test")
    probe.pyiceberg().url.return_value = "https://example.invalid/table"
    probe.name.return_value = "geo"
    probe.sql.side_effect = [harness.Refused("exists"), [], harness.Refused("insert")]
    with pytest.raises(harness.Refused, match="exists"):
        harness.geography_gate(probe, "create {t}", "insert {t}")
    probe.pyiceberg().purge_table.assert_not_called()
    with pytest.raises(harness.Refused, match="insert"):
        harness.geography_gate(probe, "create {t}", "insert {t}")
    probe.pyiceberg().purge_table.assert_called_once_with(("test", "geo"))


def test_geography_preflight_does_not_insert_after_ignored_upgrade(monkeypatch):
    from io import BytesIO

    monkeypatch.setattr("bench.auth.onelake_token", lambda: "test")
    monkeypatch.setattr(
        "urllib.request.urlopen",
        lambda request, timeout: BytesIO(b'{"metadata":{"format-version":2}}'),
    )
    probe = Mock(ns="test")
    probe.name.return_value = "geo"
    probe.t.return_value = "test.geo"
    probe.pyiceberg().url.return_value = "https://example.invalid/table"
    with pytest.raises(harness.Broken, match="still reports format 2"):
        harness.geography_gate(probe, "create {t}", "insert {t}", upgrade="upgrade {t}")
    assert [call.args[0] for call in probe.sql.call_args_list] == [
        "create test.geo",
        "upgrade test.geo",
    ]
    probe.pyiceberg().purge_table.assert_called_once_with(("test", "geo"))


def test_right_answer_and_a_failing_full_scan_is_a_yes():
    detail = harness.read_without_files("q", lambda: [(33,)], [(33,)], _fails, "4 of 4 gone")
    assert "returns [(33,)]" in detail


def test_a_read_that_opens_the_deleted_files_is_a_no():
    with pytest.raises(harness.Refused, match="so it opens them"):
        harness.read_without_files("q", _fails, [(33,)], _fails, "4 of 4 gone")


def test_a_wrong_answer_is_a_no():
    with pytest.raises(harness.Refused, match="expected"):
        harness.read_without_files("q", lambda: [(None,)], [(33,)], _fails, "4 of 4 gone")


def test_an_engine_that_skips_missing_files_proves_nothing():
    with pytest.raises(harness.Broken, match="skips missing files"):
        harness.read_without_files("q", lambda: [(220,)], [(220,)], lambda: [(220,)], "3 of 4")


def test_the_stats_files_do_not_overlap_and_hold_the_expected_answers():
    bounds = [(min(i for i, _ in f), max(i for i, _ in f)) for f in harness.STATS_FILES]
    assert all(a[1] < b[0] for a, b in zip(bounds, bounds[1:], strict=False))
    holding = [f for f in harness.STATS_FILES if any(i == harness.PRUNE_ID for i, _ in f)]
    assert len(holding) == 1
    assert [(v,) for i, v in holding[0] if i == harness.PRUNE_ID] == harness.PRUNE_EXPECTED
    assert [(bounds[-1][1],)] == harness.MAX_EXPECTED


def test_a_run_that_asks_some_probes_keeps_the_other_readings(tmp_path, monkeypatch):
    import json

    path = tmp_path / "spark.json"
    old = [{"key": "session"}, {"key": "a", "outcome": "no"}, {"key": "b", "outcome": "no"}]
    path.write_text(json.dumps({"engine": "spark", "rows": old}), encoding="utf-8")
    monkeypatch.setenv("RESULTS_FILE", str(path))
    monkeypatch.setenv("CAPABILITY_PROBES", "b,c")
    assert harness.wanted("session") and harness.wanted("create_table")
    assert harness.wanted("b") and not harness.wanted("a")
    assert harness.any_wanted([("g", "q", "session"), ("g", "q", "b")])
    assert not harness.any_wanted([("g", "q", "session"), ("g", "q", "create_table")])
    fresh = [{"key": "session"}, {"key": "b", "outcome": "supported"}, {"key": "c"}]
    harness.save_results({"engine": "spark", "version": "v", "rows": fresh})
    rows = json.loads(path.read_text(encoding="utf-8"))["rows"]
    assert [r["key"] for r in rows] == ["session", "a", "b", "c"]
    assert rows[1]["outcome"] == "no" and rows[2]["outcome"] == "supported"


def test_no_probe_list_asks_everything_and_replaces_the_file(tmp_path, monkeypatch):
    import json

    path = tmp_path / "spark.json"
    path.write_text(json.dumps({"engine": "spark", "rows": [{"key": "a"}]}), encoding="utf-8")
    monkeypatch.setenv("RESULTS_FILE", str(path))
    monkeypatch.delenv("CAPABILITY_PROBES", raising=False)
    assert harness.wanted("anything")
    harness.save_results({"engine": "spark", "version": "v", "rows": [{"key": "b"}]})
    assert [r["key"] for r in json.loads(path.read_text(encoding="utf-8"))["rows"]] == ["b"]


def test_polars_partition_overwrite_is_dynamic_and_restores_static(monkeypatch):
    monkeypatch.syspath_prepend(str(_ROOT / ".github" / "scripts" / "capability"))
    script = _ROOT / ".github" / "scripts" / "capability" / "catalog_capability_polars.py"
    spec = importlib.util.spec_from_file_location("catalog_capability_polars", script)
    polars = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(polars)
    probe = polars.PolarsCapability(None)
    probe._stats_table = Mock(return_value="table")
    probe.iceberg = Mock()
    probe.sql = Mock()
    check = Mock(return_value="only the day changed")
    monkeypatch.setattr(polars, "partition_overwrite_check", check)

    assert probe.partition_overwrite() == "only the day changed"
    commands = [call.args[0] for call in probe.sql.call_args_list]
    source = harness.merge_source(harness.OVERWRITE_DAY)
    assert commands == [
        "SET partition_overwrite = 'dynamic'",
        f"INSERT OVERWRITE TABLE lake._bench_capability.table {source}",
        "SET partition_overwrite = 'static'",
    ]
    probe._stats_table.assert_called_once_with("povw", True)
    check.assert_called_once_with(probe.iceberg.return_value, "INSERT OVERWRITE TABLE")

    probe.sql.reset_mock()
    probe.sql.side_effect = [[], RuntimeError("write failed"), []]
    with pytest.raises(RuntimeError, match="write failed"):
        probe.partition_overwrite()
    assert probe.sql.call_args.args == ("SET partition_overwrite = 'static'",)


@pytest.mark.parametrize(
    ("added", "raised", "statuses", "outcome", "cell"),
    [
        ([(4, 41), (5, 50)], False, [409, 200], "retried", "supported"),
        ([(4, 40), (5, 50)], True, [409], "refused", "supported"),
        ([(4, 40), (4, 41), (5, 50)], False, [409, 200], "duplicate", "no"),
        ([(4, 41)], False, [200], "lost", "no"),
        ([(4, 40), (5, 50)], False, [409], "corrupt", "no"),
    ],
)
def test_two_merges_of_one_new_key_must_leave_one_row(
    monkeypatch, added, raised, statuses, outcome, cell
):
    monkeypatch.syspath_prepend(str(_SCRIPT.parent))
    import isolation_duckdb as isolation

    final = sorted([*isolation.SEED, *added])
    got = isolation.classify(isolation.RACE["merge_same_key"], final, raised, statuses)
    assert got == outcome
    assert isolation.matrix_outcome("race_merge", got) == cell
