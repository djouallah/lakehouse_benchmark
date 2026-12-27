"""The dbt workload test (workload/, bench/workload/, workload.yml): offline checks.

What would otherwise fail only minutes into a real run, or -- worse -- pass green having built
nothing: a target with no model tree, a leg missing from the workflow. And the page reads exactly
the file the publish step writes, including an engine whose runner died.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

from bench.workload.config import BENCH_ENGINE, ENGINES

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "workload"
# The model tree each engine runs: gluten and sail share the Spark SQL tree, Iceblood runs the
# duckdb one.
SHARED = {
    "gluten": "spark",
    "sail": "spark",
    "iceblood": "duckdb",
}
TREE = {e: SHARED.get(e, e) for e in ENGINES}
TREES = sorted(set(TREE.values()))


def test_every_engine_has_a_target_a_model_tree_and_a_gate():
    profiles = (PROJECT / "profiles.yml").read_text(encoding="utf-8")
    project = (PROJECT / "dbt_project.yml").read_text(encoding="utf-8")
    for engine in ENGINES:
        assert re.search(rf"^    {engine}:\n", profiles, re.M), engine
        assert re.search(rf"target\.name (== '{engine}'|in \[[^\]]*'{engine}')", project), engine
        models = sorted(p.name for p in (PROJECT / "models" / "aemo" / TREE[engine]).rglob("*.sql"))
        assert len(models) == 6, (engine, models)
        assert (PROJECT / "tests" / "aemo" / TREE[engine]).is_dir(), engine
        assert (ROOT / "requirements" / f"workload_{engine}.txt").exists(), engine
        assert engine in BENCH_ENGINE


def test_the_same_models_in_every_tree():
    trees = {
        t: sorted(p.name for p in (PROJECT / "models" / "aemo" / t).rglob("*.sql")) for t in TREES
    }
    assert len({tuple(v) for v in trees.values()}) == 1, trees


def test_spark_tree_writes_iceberg_not_delta():
    for path in (PROJECT / "models" / "aemo" / "spark").rglob("*.sql"):
        text = path.read_text(encoding="utf-8")
        assert "file_format='delta'" not in text, path
        assert "USING DELTA" not in text.upper(), path


def test_workflow_default_engines_are_the_engines():
    text = (ROOT / ".github" / "workflows" / "workload.yml").read_text(encoding="utf-8")
    default = re.search(r"engines:\n(?:.*\n){2}\s+default: (\S+)", text).group(1)
    assert tuple(default.split(",")) == ENGINES


def test_the_page_reads_what_publish_writes():
    page = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
    assert 'json: "data/workload.json"' in page
    publish = (ROOT / ".github" / "scripts" / "workload_publish.py").read_text(encoding="utf-8")
    assert 'PAGE_DATA = REPO / "docs" / "data" / "workload.json"' in publish
    workflow = (ROOT / ".github" / "workflows" / "workload.yml").read_text(encoding="utf-8")
    assert "git add results/workload docs/data/workload.json" in workflow
    pages = (ROOT / ".github" / "workflows" / "pages.yml").read_text(encoding="utf-8")
    assert "dbt workload" in pages


def test_runner_script_is_not_named_like_a_dbt_plugin():
    # dbt imports every top-level dbt_* module as a plugin; the script dir is sys.path[0].
    scripts = (ROOT / ".github" / "scripts").glob("*.py")
    assert not [p.name for p in scripts if p.name.startswith("dbt_")]


def _publish():
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "workload_publish", ROOT / ".github" / "scripts" / "workload_publish.py"
    )
    publish = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(publish)
    return publish


def test_page_data_carries_the_dag_and_each_legs_models():
    publish = _publish()

    def part(engine, adapter, dag):
        return {
            "engine": engine,
            "run_id": "1",
            "status": "success",
            "build_seconds": 10.0,
            "peak_rss_mb": 9876,
            "peak_spill_mb": 3200,
            "finished": "2026-10-20T00:00:00Z",
            "versions": {"dbt-core": "1.10.0", adapter: "1.10.1"},
            "nodes": [
                {"node": "model.aemo_electricity.stg", "status": "success", "seconds": 1.5},
                {"node": "model.aemo_electricity.fct", "status": "success", "seconds": 4.0},
                {"node": "test.aemo_electricity.t", "status": "pass", "seconds": 0.1},
                {
                    "node": "test.aemo_electricity.assert_all_daily_files_processed_scada",
                    "status": "warn",
                    "seconds": 0.2,
                    "message": "Got 809 results, configured to warn if != 0",
                },
            ],
            "dag": dag,
        }

    legs = {
        "gluten": part("gluten", "dbt-spark", {"stg": {"materialized": "table", "parents": []}}),
        "duckdb": part(
            "duckdb",
            "dbt-duckdb",
            {
                "stg": {"materialized": "view", "parents": []},
                "fct": {
                    "materialized": "incremental",
                    "parents": ["stg"],
                    "strategy": "merge",
                    "merge_clauses": True,
                    "path": "models/aemo/duckdb/marts/fct.sql",
                    "sql_lines": 40,
                    "description": "A fact.",
                    "differences": ["`GROUP BY ALL` here."],
                },
            },
        ),
    }
    out = publish.page_data(legs)
    assert out["dag"]["fct"]["parents"] == ["stg"]
    assert set(out["dag"]) == {"stg", "fct"}
    assert out["legs"]["duckdb_iceberg"]["adapter"] == "dbt-duckdb 1.10.1"
    assert out["legs"]["duckdb_iceberg"]["model_seconds"] == {"stg": 1.5, "fct": 4.0}
    assert out["legs"]["duckdb_iceberg"]["models"] == 2  # the count, not the seconds
    assert out["legs"]["duckdb_iceberg"]["peak_rss_mb"] == 9876
    assert out["legs"]["duckdb_iceberg"]["peak_spill_mb"] == 3200
    assert "parity_ok" not in out
    assert out["legs"]["duckdb_iceberg"]["files_behind"] == 809
    assert out["legs"]["duckdb_iceberg"]["last_ok"]["run_id"] == "1"
    assert out["dag"]["fct"]["differences"] == ["`GROUP BY ALL` here."]
    assert out["legs"]["duckdb_iceberg"]["model_config"]["fct"]["strategy"] == "merge"
    assert out["legs"]["duckdb_iceberg"]["model_config"]["fct"]["sql_lines"] == 40


def test_every_model_says_where_the_engines_sql_differs():
    """The In production panel reads each model's meta.differences from the shared patch files."""
    import yaml

    names = set()
    for patch in ("_dimensions", "_marts"):
        doc = yaml.safe_load((PROJECT / "models" / "aemo" / f"{patch}.yml").read_text("utf-8"))
        for model in doc["models"]:
            names.add(model["name"])
            assert model["config"]["meta"]["differences"], model["name"]
    trees = {p.stem for p in (PROJECT / "models" / "aemo" / "duckdb").rglob("*.sql")}
    assert names == trees


def test_every_engine_builds_every_model_the_same_way():
    """One materialization per model on every engine: an incremental merge on the natural key.

    A merge commits against the snapshot it read, so two concurrent runs cannot insert a file
    twice; an append (or an insert-only merge, a plain append commit) would keep both. The landed
    files are dbt sources, not models, so nothing here copies them.
    """

    def config(path: Path) -> dict:
        text = re.sub(r"\{#.*?#\}", "", path.read_text(encoding="utf-8"), flags=re.S)
        block = text[text.index("config(") : text.index(")", text.index("config("))]
        return {
            "materialized": re.search(r"materialized='(\w+)'", block).group(1),
            "strategy": (re.search(r"incremental_strategy='([\w+]+)'", block) or [None, ""])[1],
            "merge_clauses": "merge_clauses" in block,
        }

    by_model: dict[str, dict] = {}
    for tree in TREES:
        for path in (PROJECT / "models" / "aemo" / tree).rglob("*.sql"):
            by_model.setdefault(path.stem, {})[tree] = config(path)
    for model, engines in by_model.items():
        for engine, c in engines.items():
            assert c == {
                "materialized": "incremental",
                "strategy": "merge",
                "merge_clauses": False,
            }, (
                model,
                engine,
                c,
            )


def test_the_archive_log_is_a_source_not_a_copy():
    """Nothing builds the landing log: it is a dbt source on every engine, and every model and
    test reads it through source()."""
    for engine in ENGINES:
        tree = PROJECT / "models" / "aemo" / TREE[engine]
        assert not list(tree.rglob("stg_*.sql")), engine
        for path in tree.rglob("*.sql"):
            assert "ref('stg_csv_archive_log')" not in path.read_text(encoding="utf-8"), path
    sources = (PROJECT / "models" / "sources.yml").read_text(encoding="utf-8")
    assert "name: csv_raw_archive_log" in sources
    assert 'external_location: "read_parquet(' in sources
    assert "location: csv_raw_archive_log.parquet" in sources  # dbt-polars' external.location
    assert not (PROJECT / "macros" / "archive_log.sql").exists()
    project = (PROJECT / "dbt_project.yml").read_text(encoding="utf-8")
    assert "\nsources:" not in project  # no engine has the source switched off


def test_merges_prune_the_target_on_a_key_column():
    """macros/merge_prune.sql bounds every fact merge by its batch's `file` (fct_summary: `date`)
    values; a fact whose key lost both would merge against the whole table again."""
    macros = (PROJECT / "macros" / "merge_prune.sql").read_text(encoding="utf-8")
    for hook in ("duckdb__get_incremental_merge_sql", "macro get_merge_sql("):
        assert hook in macros, hook
    for tree in TREES:
        for path in (PROJECT / "models" / "aemo" / tree / "marts").glob("fct_*.sql"):
            sql = path.read_text(encoding="utf-8")
            assert "'file'" in sql or "spec['unique_key']" in sql or "'date'" in sql, path


def test_an_engine_whose_runner_died_stays_on_the_page():
    """A runner killed out of memory uploads no part: the engine is carried forward as "died",
    with its last good run, not dropped from the page. An engine the run did not ask for is
    carried forward unchanged."""
    publish = _publish()
    previous = {
        "legs": {
            "polars_iceberg": {"status": "success", "last_ok": {"run_id": "7", "finished": "x"}},
            "lakesail_iceberg": {"status": "success", "last_ok": {"run_id": "7", "finished": "x"}},
        }
    }
    legs = {
        "duckdb": {"engine": "duckdb", "run_id": "8", "status": "success", "nodes": [], "dag": {}}
    }
    out = publish.page_data(legs, previous, asked=["duckdb", "polars"])
    assert out["legs"]["polars_iceberg"]["status"] == "died"
    assert out["legs"]["polars_iceberg"]["last_ok"]["run_id"] == "7"
    assert out["legs"]["lakesail_iceberg"]["status"] == "success"
    assert out["legs"]["duckdb_iceberg"]["last_ok"]["run_id"] == "8"


def test_a_leg_that_failed_before_dbt_ran_keeps_its_last_measurements():
    """No jars, no Spark: the part has neither Spark's version nor any node, and the page used to
    lose the version. A leg that failed inside dbt still shows its own run."""
    publish = _publish()
    old = {"status": "success", "versions": {"spark": "4.1.1"}, "peak_rss_mb": 9, "error": ""}
    leg = {"engine": "gluten", "run_id": "8", "status": "failed", "error": "ivy", "dag": {}}
    leg["versions"] = {"pyspark": "4.1.1"}
    previous = {"legs": {"pyspark_gluten_iceberg": old}}
    out = publish.page_data({"gluten": leg}, previous)["legs"]["pyspark_gluten_iceberg"]
    assert out == {**old, "status": "failed", "error": "ivy"}
    leg["nodes"] = [{"node": "model.x.fct", "status": "error", "seconds": 1}]
    out = publish.page_data({"gluten": leg}, previous)["legs"]["pyspark_gluten_iceberg"]
    assert out["versions"] == {"pyspark": "4.1.1"}


def test_the_workload_runs_on_a_schedule_and_publishes():
    import yaml

    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "workload.yml").read_text("utf-8"))
    assert wf[True]["schedule"], "no schedule"
    assert wf["concurrency"]["group"] != "onelake"
    grade = wf["jobs"]["grade"]
    assert any("schedule" in str(step.get("if", "")) for step in grade["steps"])
    assert "decimals" not in wf["jobs"]


def test_duckdb_stages_incremental_batches_as_views():
    """macros/duckdb_temp_view.sql: a temporary SQL relation on DuckDB is a TEMP VIEW (streamed by
    the MERGE), never a TEMP TABLE (held whole in memory, spilled uncompressed); every other
    relation and adapter forwards all extra args (e.g. dbt-duckdb 1.12's table_options) through
    the adapter's own create_table_as."""
    macro = (PROJECT / "macros" / "duckdb_temp_view.sql").read_text(encoding="utf-8")
    assert "create temporary view" in macro
    assert "target.type == 'duckdb' and temporary and language == 'sql'" in macro
    assert (
        "adapter.dispatch('create_table_as', 'dbt')"
        "(temporary, relation, compiled_code, language, *varargs, **kwargs)"
    ) in macro


def _maintain():
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "workload_maintain", ROOT / ".github" / "scripts" / "workload_maintain.py"
    )
    maintain = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(maintain)
    return maintain


def test_table_maintenance_is_one_scheduled_job_in_the_workload_queue():
    """Never concurrent with the data processing: the workload's own group, queued, never
    cancelled."""
    import yaml

    workflows = ROOT / ".github" / "workflows"
    wf = yaml.safe_load((workflows / "table_maintenance.yml").read_text("utf-8"))
    workload = yaml.safe_load((workflows / "workload.yml").read_text("utf-8"))
    group = workload["concurrency"]["group"]
    assert wf["concurrency"] == {"group": group, "cancel-in-progress": False}
    assert wf[True]["schedule"], "no schedule"
    assert list(wf["jobs"]) == ["plan", "dbt_test", "maintain", "publish"]
    assert wf["jobs"]["maintain"]["needs"] == ["plan", "dbt_test"]
    assert wf["jobs"]["maintain"]["strategy"]["max-parallel"] == 1
    assert wf["jobs"]["publish"]["needs"] == ["plan", "maintain"]
    assert wf["name"] in (workflows / "pages.yml").read_text("utf-8")


def test_the_page_reads_what_maintenance_writes():
    page = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
    assert 'json: "data/maintenance.json"' in page
    maintain = _maintain()
    assert maintain.PAGE_DATA == ROOT / "docs" / "data" / "maintenance.json"
    job = (ROOT / ".github" / "scripts" / "workload_maintain_engine.py").read_text("utf-8")
    assert re.search(r"^TARGET_MB = 128$", job, re.M)
    macro = (PROJECT / "macros" / "maintain_table.sql").read_text("utf-8")
    assert "134217728" in macro
    workflow = (ROOT / ".github" / "workflows" / "table_maintenance.yml").read_text("utf-8")
    assert "git add results/maintenance docs/data/maintenance.json" in workflow


def test_maintenance_page_data_sums_each_engine_and_keeps_errors():
    maintain = _maintain()
    record = {
        "run_id": "9",
        "run_url": "u",
        "started": "s",
        "finished": "f",
        "settings": {"target_mb": 128, "min_input_files": 5, "expire_days": 1, "orphan_days": 3},
        "versions": {},
        "tables": [
            {
                "engine": "duckdb",
                "table": "dbt_duckdb_landing.fct_scada",
                "before": {"snapshots": 30, "data_files": 400, "bytes": 2_000_000, "rows": 9},
                "after": {"snapshots": 13, "data_files": 12, "bytes": 1_900_000, "rows": 9},
                "compact": {"rewritten": 390, "added": 2, "rewritten_bytes": 1_000_000},
                "expired": 18,
                "orphans": {"deleted": 700, "failed": 1, "bytes": 5_000},
                "seconds": 3.0,
            },
            {
                "engine": "duckdb",
                "table": "dbt_duckdb_mart.dim_duid",
                "before": {"snapshots": 2, "data_files": 1, "bytes": None, "rows": None},
                "after": {"snapshots": 2, "data_files": 1, "bytes": None, "rows": None},
                "expired": 0,
                "error": {"compact": "IOException: boom"},
                "seconds": 1.0,
            },
            {"engine": "sail", "table": "dbt_sail_mart.dim_duid", "skipped": "not attempted"},
        ],
    }
    out = maintain.page_data(record)
    assert set(out["engines"]) == {BENCH_ENGINE["duckdb"], BENCH_ENGINE["sail"]}
    duck = out["engines"][BENCH_ENGINE["duckdb"]]
    assert duck["totals"] == {
        "tables": 2,
        "errors": 1,
        "skipped": 0,
        "files_before": 401,
        "files_after": 13,
        "bytes_after": 1_900_000,
        "snapshots_before": 32,
        "snapshots_after": 15,
        "compacted": 390,
        "compacted_into": 2,
        "compacted_bytes": 1_000_000,
        "expired": 18,
        "orphans_deleted": 700,
        "orphans_failed": 1,
        "orphan_bytes": 5_000,
    }
    assert duck["tables"]["dbt_duckdb_mart.dim_duid"]["error"] == {"compact": "IOException: boom"}
    sail = out["engines"][BENCH_ENGINE["sail"]]["totals"]
    assert sail["skipped"] == 1 and sail["files_before"] is None
    assert "IOException: boom" in maintain.summary(record)


def test_the_builds_do_not_test_and_maintenance_publishes_the_tests():
    """The hourly builds only build; the dbt tests run once a day in table maintenance, DuckDB
    against every leg's tables, and land in maintenance.json beside the compaction."""
    runner = (ROOT / ".github" / "scripts" / "workload_run_engine.py").read_text("utf-8")
    assert 'step("test")' not in runner
    assert '"model_row_counts"' in runner  # rows, files and SUM(mw) stay hourly
    assert '"files_behind"' in runner
    schema = (PROJECT / "macros" / "generate_schema_name.sql").read_text("utf-8")
    assert "env_var('WORKLOAD_LEG', target.name)" in schema
    maintain = _maintain()
    tests = {
        "run_url": "u",
        "finished": "f",
        "legs": {
            "lakesail_iceberg": {
                "tests": 2,
                "tests_ok": 1,
                "seconds": 9.0,
                "nodes": [
                    {"node": "test.aemo_electricity.assert_fct_scada_grain", "status": "fail"},
                    {"node": "test.aemo_electricity.not_null_x", "status": "pass"},
                ],
            }
        },
    }
    got = maintain.test_results(tests)["legs"]["lakesail_iceberg"]
    assert (got["tests"], got["tests_ok"]) == (2, 1)
    assert got["not_passed"] == {"assert_fct_scada_grain": "fail"}
    assert maintain.test_results(None) == {}


def test_maintenance_covers_every_leg():
    import yaml

    wf = (ROOT / ".github" / "workflows" / "table_maintenance.yml").read_text(encoding="utf-8")
    legs = yaml.safe_load(wf)[True]["workflow_dispatch"]["inputs"]["engines"]["default"]
    assert sorted(legs.split(",")) == sorted(ENGINES)
    assert "ALL=" + legs in wf, "the schedule's legs are the dispatch default"


def test_a_partial_maintenance_run_keeps_current_legs_and_drops_removed_ones(tmp_path, monkeypatch):
    import json

    maintain = _maintain()
    page_data = tmp_path / "maintenance.json"
    old = {
        "engines": {"polars_iceberg": {"totals": 1}, "duckrun": {"totals": 2}},
        "tools": {"polars_iceberg": {"tool": "polars"}, "duckrun": {"tool": "deltalake"}},
        "versions": {"polars": {"polars": "2"}, "duckrun": {"duckrun": "0.6"}},
    }
    page_data.write_text(json.dumps(old), encoding="utf-8")
    monkeypatch.setattr(maintain, "PAGE_DATA", page_data)
    new = {
        "engines": {"duckdb_iceberg": {"totals": 3}},
        "tools": {},
        "versions": {"duckdb": {}},
        "leg_errors": {},
        "tests": {},
    }
    page = maintain.keep_other_legs(new)
    assert set(page["engines"]) == {"duckdb_iceberg", "polars_iceberg"}
    assert set(page["tools"]) == {"polars_iceberg"}
    assert set(page["versions"]) == {"duckdb", "polars"}


def test_a_leg_whose_tests_never_ran_does_not_take_the_previous_legs(tmp_path, monkeypatch):
    """dbt stopped on Gluten before its first test and wrote no run_results.json: the record said
    39/39 passed, the previous leg's file (table maintenance 52016138170)."""
    import json
    from types import SimpleNamespace

    monkeypatch.syspath_prepend(str(ROOT / ".github" / "scripts"))
    import workload_run_engine
    import workload_test

    results = tmp_path / "target" / "run_results.json"
    results.parent.mkdir()

    class Dbt:
        def __init__(self, engine):
            self.last_error = ""

        def run(self, *args, callbacks=None):
            if os.environ["WORKLOAD_LEG"] == "gluten":
                self.last_error = "Malformed request"
                return False, 1.0
            node = {"unique_id": "test.p.not_null", "status": "pass"}
            results.write_text(json.dumps({"results": [node]}), encoding="utf-8")
            return True, 1.0

    class Reader:
        version = "4.1"

        def __init__(self, cfg): ...
        def setup(self): ...
        def refresh(self): ...
        def close(self): ...

    class Rss:
        mb = spill_mb = 0
        nodes: dict = {}

        def __init__(self, engine): ...
        def on_event(self, event): ...
        def __enter__(self):
            return self

        def __exit__(self, *exc): ...

    cfg = SimpleNamespace(run_id="1", run_url="u", dbt_env=lambda token: {})
    monkeypatch.setenv("BENCH_ENGINE", "spark")
    monkeypatch.setenv("WORKLOAD_LEG", "")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(workload_run_engine, "PROJECT", tmp_path)
    monkeypatch.setattr(workload_test, "PROJECT", tmp_path)
    monkeypatch.setattr(workload_test, "ENGINES", ("duckdb", "gluten"))
    monkeypatch.setattr(workload_test, "WorkloadConfig", SimpleNamespace(from_env=lambda: cfg))
    monkeypatch.setattr(workload_test, "SparkReader", Reader)
    monkeypatch.setattr(workload_test, "Dbt", Dbt)
    monkeypatch.setattr(workload_test, "PeakRss", Rss)
    monkeypatch.setattr(workload_test.auth, "onelake_token", lambda: "")

    out = tmp_path / "tests.json"
    assert workload_test.main(out) == 1
    legs = json.loads(out.read_text(encoding="utf-8"))["legs"]
    assert (legs["duckdb_iceberg"]["tests"], legs["duckdb_iceberg"]["tests_ok"]) == (1, 1)
    gluten = legs["pyspark_gluten_iceberg"]
    assert (gluten["tests"], gluten["tests_ok"]) == (0, 0)
    assert gluten["error"] == "Malformed request"


def test_the_daily_tests_read_every_leg_with_spark():
    """workload_test.py tests every leg with one stock Spark session on the
    `spark` target, which runs the spark tree's tests."""
    text = (ROOT / ".github" / "scripts" / "workload_test.py").read_text(encoding="utf-8")
    assert "for leg in ENGINES:" in text
    assert "SparkReader" in text and 'Dbt("spark")' in text
    profiles = (PROJECT / "profiles.yml").read_text(encoding="utf-8")
    assert re.search(r"^    spark:\n      type: spark\n      method: session\n", profiles, re.M)
    project = (PROJECT / "dbt_project.yml").read_text(encoding="utf-8")
    assert project.count("'gluten', 'sail', 'spark'") == 2  # the spark model and test trees
