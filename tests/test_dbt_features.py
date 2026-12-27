""".github/scripts/workload_features.py: a right table passes, each plausible wrong one does not."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_ROOT / ".github" / "scripts"))

import workload_features as features  # noqa: E402

from bench.workload.config import ENGINES  # noqa: E402

SNAP = ("id", "v", "dbt_valid_to")
IDV = ("id", "v")
APPEND = ("id", "v", "old", "extra")
SYNC = ("id", "v", "extra")


def _rows(columns, *values):
    return [dict(zip(columns, v, strict=True)) for v in values]


@pytest.mark.parametrize(
    ("check", "right", "wrong"),
    [
        (
            features.check_snapshot,
            _rows(SNAP, (1, "old", "2026-01-02"), (1, "new", None), (2, "same", None)),
            [
                _rows(SNAP, (1, "old", None), (1, "new", None), (2, "same", None)),  # not closed
                _rows(SNAP, (1, "new", None), (2, "same", None)),  # overwritten
            ],
        ),
        (
            features.check_microbatch,
            _rows(IDV, (1, 1), (2, 200), (3, 3)),
            [
                _rows(IDV, (2, 200)),  # the other days are gone
                _rows(IDV, (1, 1), (2, 2), (2, 200), (3, 3)),  # appended, not replaced
                _rows(IDV, (1, 100), (2, 200), (3, 300)),  # every day re-run
            ],
        ),
        (
            features.check_append,
            _rows(APPEND, (1, 10, 100, None), (2, 21, 200, 5), (3, 30, 300, 5)),
            [_rows(APPEND[:3], (1, 10, 100), (2, 21, 200), (3, 30, 300))],  # column ignored
        ),
        (
            features.check_sync,
            _rows(SYNC, (1, 10, None), (2, 21, 5), (3, 30, 5)),
            [_rows(APPEND, (1, 10, 100, None), (2, 21, None, 5), (3, 30, None, 5))],  # old kept
        ),
    ],
)
def test_a_wrong_table_is_not_a_pass(check, right, wrong):
    assert check(right) == ""
    for rows in wrong:
        assert check(rows)


def test_a_broken_leg_keeps_its_last_answers():
    def part(engine, **extra):
        return {
            "engine": engine,
            "run": "2",
            "url": "u",
            "date": "d",
            "versions": {"dbt-core": "1", "dbt-x": "3"},
            "features": {"snap_check": {"o": "no", "n": "why"}},
            **extra,
        }

    old = {"legs": {"polars_iceberg": {"run": "1"}, "duckrun": {"run": "1"}}}
    legs = features.page_data([part("duckdb"), part("polars", error="login")], old)["legs"]
    assert legs["polars_iceberg"] == {"run": "1"}
    assert legs["duckdb_iceberg"]["adapter"] == "dbt-x 3"
    assert set(legs) == {"duckdb_iceberg", "polars_iceberg"}


def test_every_node_is_a_file_and_every_target_is_in_the_workflow():
    import yaml

    project = _ROOT / "dbt_features"
    files = {p.stem for d in ("models", "snapshots") for p in (project / d).glob("*.sql")}
    assert files == set(features.NODES)
    for name in features.SHARED_MACROS:
        assert (_ROOT / "workload" / "macros" / name).exists()
    text = (_ROOT / ".github" / "workflows" / "dbt_features.yml").read_text(encoding="utf-8")
    default = yaml.safe_load(text)[True]["workflow_dispatch"]["inputs"]["engines"]["default"]
    assert tuple(default.split(",")) == ENGINES


def test_the_page_shows_every_feature_that_is_asked():
    page = (_ROOT / "docs" / "index.html").read_text(encoding="utf-8")
    block = page[page.index("const DBT_FEATURE_COLS = [") :].split("];")[0]
    for node in set(features.NODES) - {"feat_merge"}:
        assert f"{node}:" in block, node
