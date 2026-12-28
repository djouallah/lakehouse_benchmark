""".github/scripts/sql_probes.py: rows earn a grade, and every engine answers the same needs."""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / ".github" / "scripts"))

import sql_probes as probes  # noqa: E402


def test_every_engine_is_asked_the_same_needs():
    needs = []
    for engine in sorted(set(probes.ENGINES.values())):
        spec = probes.parse((probes.PROBES / engine).read_text(encoding="utf-8"))
        needs.append([(p["id"], p["need"]) for p in spec["probes"]])
        for probe in spec["probes"]:
            assert probe["tries"], (engine, probe["id"])
            for trial in probe["tries"]:
                assert trial["expect"] is not None, (engine, probe["id"])
                assert trial["statements"], (engine, probe["id"])
    assert needs[0] == needs[1] == needs[2]


def test_a_refused_setup_statement_is_quoted_only_when_the_try_fails():
    def execute(sql):
        if sql != "works":
            raise ValueError(f"cannot {sql}")
        return [(1,)]

    ok = {"expect": [[1]], "statements": ["works"]}
    assert probes.attempt(execute, ["declare"], ok) == ""
    needs_it = {"expect": [[1]], "statements": ["use it"]}
    assert "cannot declare" in probes.attempt(execute, ["declare"], needs_it)


def test_page_data_has_a_cell_per_engine_and_a_group_per_probe():
    spec = probes.parse((probes.PROBES / "duckdb.sql").read_text(encoding="utf-8"))
    for probe in spec["probes"]:
        for trial in probe["tries"]:
            trial["error"] = "refused" if trial["grade"] == "native" else ""
        probe["grade"] = probes.grade(probe["tries"])
    parts = [{"engine": e, "versions": {e: "1"}, "probes": spec["probes"]} for e in probes.ENGINES]
    data = probes.page_data(parts, {"run": "1", "url": "u", "date": "d"})
    assert {row["group"] for row in data["rows"]} == set(data["groups"])
    assert all(list(row["cells"]) == list(data["engines"]) for row in data["rows"])
    cell = next(r for r in data["rows"] if r["label"].startswith("INSERT"))["cells"]
    assert cell["duckdb_iceberg"]["o"] == "workaround"
    assert "refused" in cell["duckdb_iceberg"]["n"]


def test_a_file_only_names_its_own_engines_namespaces():
    text = probes.rename("from dev.t join prod.t; create schema dev_new; 'dev' device", "duckdb")
    assert text == (
        "from sqlprobe_duckdb_dev.t join sqlprobe_duckdb_prod.t; "
        "create schema sqlprobe_duckdb_dev_new; 'sqlprobe_duckdb_dev' device"
    )


def _attempt(expect, answers):
    def execute(sql):
        if isinstance(answers[sql], Exception):
            raise answers[sql]
        return answers[sql]

    return probes.attempt(execute, [], {"expect": expect, "statements": list(answers)})


def test_wrong_rows_and_early_errors_do_not_pass():
    assert _attempt([[2], [1]], {"q": [(1,), (2,)]}) == ""
    assert _attempt([[1.5]], {"q": [("1.5",)]})
    assert _attempt([[1], [2]], {"q": [(1,), (1,)]})
    stop = {"error": "bad rows"}
    assert _attempt(stop, {"q": ValueError("bad rows")}) == ""
    assert _attempt(stop, {"q": ValueError("no such function: error")})
    assert _attempt(stop, {"first": ValueError("bad rows"), "q": [(1,)]})


def test_grade_is_the_best_passing_try():
    failed = {"grade": "native", "error": "x"}
    native = {"grade": "native", "error": ""}
    other = {"grade": "workaround", "error": ""}
    assert probes.grade([failed]) == "no"
    assert probes.grade([failed, other]) == "workaround"
    assert probes.grade([other, native]) == "native"
