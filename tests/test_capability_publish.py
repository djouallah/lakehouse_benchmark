""".github/scripts/capability_publish.py: the grid it accepts is one docs/index.html can draw."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).parent.parent / ".github" / "scripts" / "capability_publish.py"
_spec = importlib.util.spec_from_file_location("capability_publish", _SCRIPT)
capability_publish = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(capability_publish)

PAGE = (Path(__file__).parent.parent / "docs" / "index.html").read_text(encoding="utf-8")


def _grid(**overrides):
    grid = {
        "engines": {"duckdb_iceberg": {"version": "v2", "run": "1", "url": "u", "date": "d"}},
        "groups": ["Write"],
        "rows": [
            {"group": "Write", "label": "DELETE", "cells": {"duckdb_iceberg": {"o": "supported"}}}
        ],
    }
    grid.update(overrides)
    return grid


def test_a_well_formed_grid_passes():
    assert capability_publish.check(_grid())["rows"][0]["label"] == "DELETE"


def test_an_engine_without_a_label_is_refused():
    engines = {"mystery_iceberg": {"version": "1", "run": "1", "url": "u", "date": "d"}}
    with pytest.raises(SystemExit, match="mystery_iceberg"):
        capability_publish.check(_grid(engines=engines))


def test_an_unknown_outcome_is_refused():
    rows = [{"group": "Write", "label": "DELETE", "cells": {"duckdb_iceberg": {"o": "maybe"}}}]
    with pytest.raises(SystemExit, match="maybe"):
        capability_publish.check(_grid(rows=rows))


def test_the_page_draws_every_outcome_the_publisher_accepts():
    for outcome in capability_publish.OUTCOMES:
        assert f'"{outcome}"' in PAGE or f"{outcome}:" in PAGE, outcome


def test_merge_readings_never_overwrites_a_real_reading_with_skipped(tmp_path, monkeypatch):
    import json

    script = (
        Path(__file__).parent.parent / ".github" / "scripts" / "capability" / "merge_readings.py"
    )
    spec = importlib.util.spec_from_file_location("merge_readings", script)
    merge_readings = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(merge_readings)

    parts = tmp_path / "parts"
    results = tmp_path / "results"
    parts.mkdir()
    results.mkdir()

    prior = {
        "engine": "sail",
        "version": "0.8.0",
        "rows": [
            {"key": "remove_orphan_files", "outcome": "supported", "detail": "gone"},
            {"key": "ctas", "outcome": "supported", "detail": "ok"},
        ],
    }
    fresh = {
        "engine": "sail",
        "version": "0.8.0",
        "rows": [
            {"key": "remove_orphan_files", "outcome": "skipped", "detail": "0.7 h old"},
            {"key": "ctas", "outcome": "no", "detail": "failed"},
        ],
    }
    (results / "sail.json").write_text(json.dumps(prior), encoding="utf-8")
    (parts / "sail.json").write_text(json.dumps(fresh), encoding="utf-8")

    monkeypatch.delenv("CAPABILITY_PROBES", raising=False)
    merge_readings.main(str(parts), str(results))
    merged = json.loads((results / "sail.json").read_text(encoding="utf-8"))
    by_key = {r["key"]: r for r in merged["rows"]}
    assert by_key["remove_orphan_files"]["outcome"] == "supported"
    assert by_key["ctas"]["outcome"] == "no"

    # Another version's answer is not this one's.
    (results / "sail.json").write_text(json.dumps({**prior, "version": "0.7.3"}), encoding="utf-8")
    merge_readings.main(str(parts), str(results))
    merged = json.loads((results / "sail.json").read_text(encoding="utf-8"))
    by_key = {r["key"]: r for r in merged["rows"]}
    assert by_key["remove_orphan_files"]["outcome"] == "skipped"
