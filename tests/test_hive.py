"""The Hive support grid: what a probe calls a yes, and what the renderer makes of it."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / ".github" / "scripts" / "capability"))

import hive_probe  # noqa: E402
import render_hive  # noqa: E402
from harness import Broken, NoOp, Refused  # noqa: E402

from bench.capability.hive import DAYS, Fixture, data_file  # noqa: E402


class _Lake:
    """OneLake in memory: a leaf is there until it is deleted."""

    def __init__(self):
        self.there: dict[str, set[str]] = {}

    def fixture(self, name):
        fx = Fixture("ws", name)
        self.there[name] = {f.leaf for f in fx.files}
        return fx

    def folder_fixture(self, name, partitioned):
        return self.fixture(name)

    def names(self, fx):
        return sorted(self.there[fx.relative])

    def corrupt(self, fx, files):
        self.there[fx.relative] -= {f.leaf for f in files}

    def add_file(self, fx, day):
        new = data_file(day, len(fx.of(day)) + 1)
        fx.files.append(new)
        self.there[fx.relative].add(new.leaf)
        return new


class _Engine(hive_probe.HiveProbe):
    """An engine that follows manifests. `prunes`: a filter opens only its files. `skips`: a
    missing file is not an error. `cached`: the files are listed once. `drops_files`: DROP TABLE
    deletes them."""

    def __init__(self, prunes=True, skips=False, cached=False, drops_files=False):
        self.lake, self._names, self.drops_files = _Lake(), 0, drops_files
        self.prunes, self.skips, self.cached = prunes, skips, cached

    def sql(self, statement):
        if isinstance(statement, str):  # DROP TABLE
            if self.drops_files:
                self.lake.there[statement.split()[-1]].clear()
            return []
        return super().sql(statement)

    def execute(self, statement):
        fx, where = statement
        wanted = [f for f in fx.files if where in (None, f.day)]
        there = self.lake.there[fx.relative]
        if not self.skips and any(
            f.leaf not in there for f in (wanted if self.prunes else fx.files)
        ):
            raise RuntimeError("404 not found")
        return [row for f in wanted if f.leaf in there for row in f.rows]

    def manifest_plans(self, fx):
        seen = Fixture(fx.workspace, fx.relative) if self.cached else fx
        day = lambda where: DAYS[1] if where else None  # noqa: E731
        query = lambda cols, where: [(seen, day(where))]  # noqa: E731
        return [hive_probe.Plan("fake", query, table=fx.relative)]

    def table_plans(self, fx, partitioned):
        return self.manifest_plans(fx)


def test_a_pruned_read_is_a_yes_only_when_the_other_files_were_never_opened():
    assert "a full scan fails" in _Engine().manifest_prune()
    with pytest.raises(Refused, match="opens them"):
        _Engine(prunes=False).manifest_prune()
    with pytest.raises(Broken, match="skips missing files"):
        _Engine(skips=True).manifest_prune()


def test_a_manifest_read_once_does_not_pass_for_an_updated_one():
    assert "read by the next query" in _Engine().manifest_update()
    with pytest.raises(NoOp, match="the next query returns"):
        _Engine(cached=True).manifest_update()


def test_a_table_over_a_folder_prunes_sees_new_files_and_drops_without_them():
    assert "a full scan fails" in _Engine().table_prune()
    with pytest.raises(Refused, match="opens them"):
        _Engine(prunes=False).table_prune()
    assert "read by the next query" in _Engine().table_new_file()
    with pytest.raises(NoOp, match="the next query returns"):
        _Engine(cached=True).table_new_file()
    assert "still there" in _Engine().table_drop()
    with pytest.raises(NoOp, match="left 0 of"):
        _Engine(drops_files=True).table_drop()


def test_every_refusal_is_quoted_and_the_first_plan_that_works_wins():
    plans = [hive_probe.source(how, how) for how in ("one", "two")]

    def ask(plan):
        if plan.how == "one":
            raise Refused("no such function")
        return "rows"

    assert hive_probe.first_that_works(plans, ask) == "two: rows"
    with pytest.raises(Refused, match="one: no such function"):
        hive_probe.first_that_works(plans[:1], ask)


@pytest.mark.parametrize("method", ["parquet_missing", "parquet_glob"])
def test_optional_inputs_must_keep_both_good_files_and_reject_corruption(method):
    engine = _Engine()
    engine.lake.parquet_fixture = lambda name, state: state
    engine.parquet_plans = lambda state, leaves: [
        hive_probe.source("default", state),
        hive_probe.source("optional", "optional_" + state),
    ]
    good = [(1, 10), (2, 20)]
    answers = {
        "intact": [*good, (3, 30)],
        "missing": Refused("not found"),
        "optional_intact": [*good, (3, 30)],
        "optional_missing": good,
        "optional_corrupt": Refused("bad parquet"),
    }

    def sql(statement):
        result = answers[statement.split()[-1]]
        if isinstance(result, Exception):
            raise result
        return result

    engine.sql = sql
    ask = getattr(engine, method)
    assert "default (missing) failed; optional" in ask()
    answers["optional_corrupt"] = good
    with pytest.raises(NoOp, match="also accepts"):
        ask()
    answers["optional_missing"] = good[:1]
    with pytest.raises(NoOp, match="expected"):
        ask()


def test_values_agree_across_drivers_and_a_wrong_one_is_not_an_error():
    assert hive_probe.typed(("id", "v"), [("1.0", "-5.0")]) == [(1, -5)]
    with pytest.raises(NoOp):
        hive_probe.typed(("id",), [(1.5,)])
    rows = [("1", "abfss://x/raw/a.csv")]
    assert hive_probe.typed(("id", "file"), rows) == [(1, "a.csv")]
    assert "1c52" not in hive_probe.one_line("In SQL: read_csv('abfss://1c52481c-0523-4a...")
    with pytest.raises(NoOp):
        hive_probe.typed(("id",), [("1,2",)])


def test_the_grid_has_every_probe_and_every_client_has_a_script_and_a_workflow_option():
    keys = [key for _, _, key in render_hive.TABLE]
    assert keys == [key for _, _, key in hive_probe.PROBES if key != "session"]
    workflow = (_ROOT / ".github" / "workflows" / "hive_capability.yml").read_text("utf-8")
    assert f"default: {','.join(render_hive.ENGINES)}\n" in workflow
    scripts = _ROOT / ".github" / "scripts" / "capability"
    for client in render_hive.ENGINES:
        assert (scripts / f"hive_capability_{client}.py").exists(), client


def test_the_grid_orders_engines_by_what_they_support():
    def reading(outcome):
        rows = [{"key": k, "outcome": outcome, "detail": "why"} for _, _, k in render_hive.TABLE]
        return {"version": "1", "run": "1", "url": "u", "date": "d", "rows": rows}

    grid = render_hive.site_matrix({"spark": reading("no"), "duckdb": reading("supported")})
    assert list(grid["engines"]) == ["duckdb_iceberg", "pyspark_iceberg"]
    assert grid["rows"][0]["cells"] == {
        "duckdb_iceberg": {"o": "supported"},
        "pyspark_iceberg": {"o": "no", "n": "why"},
    }
