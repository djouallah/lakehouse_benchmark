""".github/scripts/sql_probes.py: rows earn a grade, and every engine answers the same needs."""

from __future__ import annotations

import sys
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / ".github" / "scripts"))

import sql_probes as probes  # noqa: E402


def test_every_engine_is_asked_the_same_needs():
    needs = []
    for engine in probes.ENGINES:
        spec = probes.parse((probes.PROBES / f"{engine}.sql").read_text(encoding="utf-8"))
        needs.append([(p["id"], p["need"]) for p in spec["probes"]])
        for probe in spec["probes"]:
            assert probe["tries"], (engine, probe["id"])
            for trial in probe["tries"]:
                assert trial["expect"] is not None, (engine, probe["id"])
                assert trial["statements"], (engine, probe["id"])
    assert needs[0] == needs[1] == needs[2]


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
