""".github/scripts/capability/parquet_layout.py: what the footers are graded on, and the grid."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(_ROOT / ".github" / "scripts" / d) for d in ("capability", ".")]

import parquet_layout as pq  # noqa: E402
import render_parquet  # noqa: E402

RLE = "RLE_DICTIONARY"
M = 1_000_000


def stats(*data: str) -> str:
    pages = [{"page_type": "DATA_PAGE", "encoding": e, "count": 1} for e in data]
    return json.dumps([{"page_type": "DICTIONARY_PAGE", "encoding": "PLAIN", "count": 1}, *pages])


ALL_DICTIONARY = stats(RLE)


def chunk(group=0, rows=4 * M, name=pq.KEY, said=ALL_DICTIONARY, low=1, high=9, **other):
    """One row of CHUNKS, a dictionary-encoded chunk of the key unless told otherwise."""
    page, encodings = other.get("page", 4), other.get("encodings", f"PLAIN, RLE, {RLE}")
    values, nulls = other.get("values", rows), other.get("nulls", 0)
    return (
        other.get("file", "a"),
        group,
        rows,
        name,
        encodings,
        said,
        page,
        values,
        nulls,
        low,
        high,
    )


def passes(check, chunks, descents=0) -> bool:
    return pq.grade(check, pq.layout(chunks, descents))[0]


def test_a_small_last_row_group_is_allowed_and_small_ones_throughout_are_not():
    assert passes("groups", [chunk(0), chunk(1), chunk(2, rows=300_000)])
    assert not passes("groups", [chunk(0), chunk(1, rows=600_000)])
    assert not passes("groups", [chunk(i, rows=262_144) for i in range(16)])
    assert not passes("groups", [chunk(0, rows=20 * M)])


def test_row_groups_are_counted_once_per_file_not_once_per_column():
    found = pq.layout(
        [chunk(0), chunk(0, name="b"), chunk(0, file="b"), chunk(0, file="b", name="b")]
    )
    assert found["groups"] == [4 * M, 4 * M] and found["files"] == 2


@pytest.mark.parametrize("encoding", ["PLAIN", "DELTA_BINARY_PACKED"])
def test_one_chunk_that_leaves_the_dictionary_fails_its_column(encoding):
    good = [chunk(0), chunk(1, low=9, high=12)]
    assert passes("dictionary", good)
    ok, share, reading = pq.grade(
        "dictionary", pq.layout([*good, chunk(1, name="b", said=stats(RLE, encoding))])
    )
    assert not ok and share == pytest.approx(2 / 3)
    assert f"b ({encoding} in 1 of 1)" in reading


def test_an_undeclared_dictionary_counts_as_one_but_not_as_declared():
    undeclared = [chunk(said=None)]
    assert passes("dictionary", undeclared) and not passes("declared", undeclared)
    assert not passes("dictionary", [chunk(said=None, page=None, encodings="PLAIN, RLE")])
    assert not passes("dictionary", [chunk(said=None, encodings="PLAIN, DELTA_BYTE_ARRAY")])
    assert passes("declared", [chunk()])


def test_an_all_null_chunk_needs_no_dictionary_and_has_no_range():
    empty = chunk(1, said=stats("PLAIN"), nulls=4 * M, low=None, high=None)
    assert passes("dictionary", [chunk(0), empty])
    assert passes("sorted", [chunk(0), empty])


def test_sorted_row_groups_may_share_a_boundary_and_lie_in_any_order():
    assert passes("sorted", [chunk(0, low=5, high=9), chunk(1, low=1, high=5)], descents=1)
    assert not passes("sorted", [chunk(0, low=1, high=6), chunk(1, low=5, high=9)])
    assert not passes("sorted", [chunk(0, low=1, high=5), chunk(1, low=5, high=9)], descents=500)
    assert not passes("sorted", [chunk(low=None, high=None)])  # no statistics is no proof


def test_an_order_kept_inside_each_file_only_is_a_no_and_a_lost_one_a_no_op():
    apart = [chunk(0, low=1, high=9), chunk(1, low=1, high=9)]
    recipe = pq.Recipe(())
    got = [
        pq.outcome("sorted", pq.TUNED, recipe, pq.layout(apart, descents), None)
        for descents in (1, 500)
    ]
    assert [o for o, _ in got] == ["no", "no-op"]
    assert "in order inside" in got[0][1] and "500 rows out of order" in got[1][1]


def test_a_setting_that_changes_nothing_is_a_no_op_and_one_that_helps_a_little_is_a_no():
    recipe = pq.Recipe((), "how", {"groups": "size"})

    def result(after, before, check="groups", recipe=recipe):
        found = [pq.layout([chunk(i, rows=n) for i, n in enumerate(rows)], 0) for rows in after]
        base = pq.layout([chunk(i, rows=n) for i, n in enumerate(before)], 0)
        return [pq.outcome(check, pq.TUNED, recipe, f, base)[0] for f in found]

    small = [262_144] * 8
    assert result([small, [4 * M, 4 * M], [2 * M, *small]], small) == ["no-op", "supported", "no"]
    assert result([small], small, recipe=pq.Recipe(())) == ["no"]  # the writer has no setting


def test_a_failed_write_is_a_no_and_a_lost_job_or_a_short_table_is_not_an_answer():
    good = pq.layout([chunk()], 0)
    part = {"tables": {v: {"error": ""} for v in (pq.DEFAULT, pq.TUNED)}}
    part["tables"][pq.TUNED]["error"] = "out of memory"

    def outcomes(part, layouts):
        return {r["key"]: r["outcome"] for r in pq.rows_for("duckdb", part, layouts)}

    got = outcomes(part, {pq.DEFAULT: good})
    assert got["default_groups"] == "supported" and got["tuned_sorted"] == "no"
    short = outcomes(part, {pq.DEFAULT: {**good, "error": "3 rows written, not 4"}})
    assert short["default_groups"] == "broken"
    assert set(outcomes(None, {}).values()) == {"broken"}


def test_the_grid_has_every_check_of_every_client():
    from capability_publish import check
    from render_readme import ENGINES

    assert set(pq.RECIPES) == set(ENGINES) - {"pyiceberg"}  # a library, not an engine
    good = pq.layout([chunk()], 0)
    part = {"tables": {v: {"error": ""} for v in (pq.DEFAULT, pq.TUNED)}}
    run = {"version": "1", "run": "1", "url": "u", "date": "d"}
    data = {
        "duckdb": {**run, "rows": pq.rows_for("duckdb", None, {})},
        "sail": {**run, "rows": pq.rows_for("sail", part, dict.fromkeys(part["tables"], good))},
    }
    grid = check(render_parquet.site_matrix(data))
    assert list(grid["engines"]) == ["lakesail_iceberg", "duckdb_iceberg"]  # most checks met first
    assert len(grid["rows"]) == 7
    tuned = grid["rows"][3]["cells"]["lakesail_iceberg"]
    assert tuned["o"] == "supported" and "write.parquet.dict-size-bytes = " in tuned["n"]


def test_every_client_is_in_the_workflow():
    import yaml

    text = (_ROOT / ".github" / "workflows" / "parquet_layout.yml").read_text(encoding="utf-8")
    default = yaml.safe_load(text)[True]["workflow_dispatch"]["inputs"]["clients"]["default"]
    assert sorted(default.split(",")) == sorted(pq.RECIPES)
