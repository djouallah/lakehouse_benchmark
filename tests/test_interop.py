""".github/scripts/capability/interop.py: what a reader is judged on, and the grid."""

from __future__ import annotations

import datetime as dt
import sys
from decimal import Decimal
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / ".github" / "scripts" / "capability"))

import interop  # noqa: E402
from harness import Refused  # noqa: E402


def test_the_same_values_from_different_drivers_are_equal():
    utc = dt.UTC
    typed = [(2, Decimal("-0.01"), dt.date(1969, 12, 31), dt.datetime(2026, 1, 2, 3, 4, 5, 6))]
    text = [("2", "-0.01", "1969-12-31", "2026-01-02 03:04:05.000006")]
    zoned = [(2, -0.01, "1969-12-31", dt.datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=utc))]
    columns = ("id", "amount", "d", "ts")
    assert interop.normalize(columns, typed) == interop.normalize(columns, text)
    assert interop.normalize(columns, typed) == interop.normalize(columns, zoned)


@pytest.mark.parametrize(
    ("column", "written", "read"),
    [
        ("amount", "12.34", Decimal("12.3")),
        ("amount", "12.34", Decimal("12.341")),
        ("d", "2026-01-02", dt.datetime(2026, 1, 1, 23)),
        ("ts", "2026-01-02 03:04:05.123456", "2026-01-02 03:04:05.123"),
        ("name", None, ""),
        ("name", "d\u00e9j\u00e0 vu", "d?j? vu"),
    ],
)
def test_a_changed_value_is_a_difference(column, written, read):
    expected = interop.normalize((column,), [(written,)])
    assert interop.difference(expected, interop.normalize((column,), [(read,)]))


def test_a_duplicated_or_missing_row_is_a_difference():
    one = interop.normalize(("id",), [(1,)])
    assert interop.difference(one, one + one)
    assert interop.difference(one, [])


class _Engine:
    """An engine that refuses what it is told to, and counts nothing."""

    def __init__(self, *refuses):
        self.refuses = refuses

    def _ask(self, step):
        if step in self.refuses:
            raise Refused(f"no {step}")

    def create(self, what, columns, partitioned):
        self._ask("partitioned" if partitioned else "create")
        for column in columns:
            self._ask(column)
        return what

    def insert(self, table, columns, rows):
        self._ask("late" if len(rows) == 1 else "seed")

    def delete(self, table):
        self._ask("delete")

    def update(self, table):
        self._ask("update")

    def add_column(self, table):
        self._ask("add_column")


def _ids(entry):
    return [row[0] for row in entry["expected"]]


def test_a_reader_is_judged_on_what_the_writer_could_write():
    full = interop.write_table(_Engine(), "changed", [])
    assert full["columns"][-1] == "extra" and _ids(full) == ["2", "3", "4", "5"]
    assert ["2", "-0.01", "1969-12-31", "1969-12-31 23:59:59.999999", "changed", None] in full[
        "expected"
    ]

    partial = interop.write_table(_Engine("delete", "add_column", "ts"), "changed", [])
    assert partial["columns"] == ["id", "amount", "d", "name"]
    assert _ids(partial) == ["1", "2", "3", "4"]  # no DELETE, and no INSERT without the column
    assert {"delete", "add_column"} <= {s["step"] for s in partial["skipped"]}

    flat = interop.write_table(_Engine("partitioned"), "changed", [])
    assert flat["columns"][:5] == list(interop.COLUMNS)
    assert flat["table"] and flat["skipped"][0]["why"] == "no partitioned"
    assert interop.missing(full) == ""
    assert interop.missing(flat) == " (no partitions)"
    assert interop.missing(partial) == " (no ts, DELETE, new column)"

    nothing = interop.write_table(_Engine("create", "partitioned"), "changed", [])
    assert nothing["table"] is None and nothing["expected"] == []


def test_the_grid_has_a_cell_for_every_writer_reader_and_table():
    from bench.charts import API_LABEL, LABEL

    entry = {"table": "t", "columns": ["id"], "expected": [["1"]], "skipped": []}
    written = {
        "spark": {"tables": {"plain": entry, "changed": entry}},
        "duckdb": {"tables": {}, "error": "no session"},
    }
    yes = {f"spark/{k}": {"o": "supported"} for k in interop.KINDS}
    no = {f"duckdb/{k}": {"o": "skipped", "n": "not written"} for k in interop.KINDS}
    read = {
        "spark": {"version": "4", "cells": {}, "error": "died"},
        "duckdb": {"version": "2", "cells": {**yes, **no}},
    }
    out = interop.grid(written, read, {"run": "1", "url": "u", "date": "d"})
    assert list(out["engines"]) == ["duckdb_iceberg", "pyspark_iceberg"]  # most tables read first
    assert set(out["engines"]) <= set(LABEL) | set(API_LABEL)
    assert len(out["rows"]) == 4
    for row in out["rows"]:
        assert row["group"] in out["groups"] and list(row["cells"]) == list(out["engines"])
        assert row["cells"]["pyspark_iceberg"] == {"o": "broken", "n": "died"}
    assert interop.not_written(written["duckdb"], "plain") == "not written: no session"
    assert interop.not_written(written["spark"], "plain") == ""


def test_every_interop_client_is_a_capability_client_and_in_the_workflow():
    import yaml
    from render_readme import ENGINES

    assert set(interop.CLIENTS) == set(ENGINES)
    text = (_ROOT / ".github" / "workflows" / "interop.yml").read_text(encoding="utf-8")
    default = yaml.safe_load(text)[True]["workflow_dispatch"]["inputs"]["clients"]["default"]
    assert sorted(default.split(",")) == sorted(interop.CLIENTS)
    assert f"length == {len(interop.CLIENTS)}" in text
