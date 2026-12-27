"""docs/index.html, the interactive results page: every engine has its chart colours and label."""

from __future__ import annotations

from pathlib import Path

from bench.charts import DARK, LABEL, LIGHT

PAGE = (Path(__file__).parent.parent / "docs" / "index.html").read_text(encoding="utf-8")


def rows(name: str) -> str:
    """The text of one `const NAME = [ ... ];` table on the page."""
    start = PAGE.index(f"const {name} = [")
    return PAGE[start : PAGE.index("\n];", start)]


def test_every_engine_has_its_chart_colours_and_label():
    for engine, label in LABEL.items():
        assert f"--{engine}: {LIGHT[engine]};" in PAGE, engine
        assert f"--{engine}: {DARK[engine]};" in PAGE, engine
        assert f'{engine}: "{label}"' in PAGE, engine


def test_every_engine_has_an_engines_row():
    for engine in LABEL:
        assert f'engine: "{engine}"' in rows("ENGINE_ROWS"), engine
        row = rows("ENGINE_ROWS").split(f'engine: "{engine}"')[1].split("{ engine:")[0]
        for field in ('install: "', 'runs: "', 'scheduling: "'):
            assert field in row, (engine, field)
        assert 'execution: "Columnar"' in row or 'execution: "Row"' in row, engine
        # The overview's cluster facts split the engines on this field.
        assert 'machines: "Cluster"' in row or 'machines: "One"' in row, engine


def test_the_lakehouse_is_the_first_tab_and_the_landing_page():
    """The premise first: any engine, one catalog; then how a commit works."""
    assert (
        rows("GROUPS")
        .split("\n")[1]
        .strip()
        .startswith(
            '{ id: "lakehouse", title: "Lakehouse", '
            "subs: [TIMELINE, OVERVIEW, ARCH, ANATOMY, PRUNING, PLANS, ENGINES] },"
        )
    )
    assert "const state = { suite: TIMELINE.id," in PAGE


def test_the_real_workload_tab_reads_the_measured_workload():
    """The In production tab draws the latest run: a card per leg and dbt's own DAG."""
    assert (
        'const REAL_WORKLOAD = { id: "workload", title: "In production", '
        'json: "data/workload.json" };' in PAGE
    )
    assert "const { W, H, NW, NH, pos } = dagLayout(w.dag);" in PAGE
    for gone in ("SC_COLS", "REAL_COLS", "DBT_ROWS", "WORKLOAD_ROWS"):
        assert gone not in PAGE, gone


def test_issue_links_that_left_the_dbt_rows_are_still_on_the_page():
    """The Bug reports tab is built from the links on this page; none may drop off."""
    for link in (
        "https://github.com/datamindedbe/dbt-polars/issues/32",
        "https://github.com/lakehq/sail/pull/2571",
        "https://github.com/pola-rs/polars/issues/30074",
        "https://github.com/duckdb/duckdb/issues/27503",
    ):
        assert link in PAGE, link


def test_one_table_format_tab_with_iceberg_and_delta():
    import json

    assert '{ id: "features", title: "Table format support", subs: [CAPABILITY, DELTA] }' in PAGE
    cap_path = Path(__file__).parent.parent / "docs" / "data" / "capability.json"
    cap = json.loads(cap_path.read_text(encoding="utf-8"))
    maintenance = [r["label"] for r in cap["rows"] if r["group"] == "Maintenance"]
    assert maintenance == [
        "Compaction",
        "Rewrite manifests",
        "Expire snapshots",
        "Delete expired files",
        "Remove orphan files",
    ]
    # Bringing existing Parquet into a table is a write, not maintenance, in both grids.
    writes = [r["label"] for r in cap["rows"] if r["group"] == "Writes"]
    assert "Add existing Parquet files" in writes


def test_both_formats_share_their_groups_and_basic_is_the_mvp():
    """Basic, the first group, is the minimum to use a format: attach, create, read, append,
    append safely. CTAS and changing existing rows are Writes. Delta has every Iceberg group, in the
    same order, plus Tables written by Spark: Delta is still mostly written by Spark, so reading
    and writing a table Spark wrote with its features on is a group of its own."""
    import json

    data = Path(__file__).parent.parent / "docs" / "data"
    cap = json.loads((data / "capability.json").read_text(encoding="utf-8"))
    delta = json.loads((data / "delta.json").read_text(encoding="utf-8"))
    assert [g for g in delta["groups"] if g in cap["groups"]] == cap["groups"]
    assert set(delta["groups"]) - set(cap["groups"]) == {"Tables written by Spark"}
    assert cap["groups"][0] == "Basic"
    assert [r["label"] for r in cap["rows"] if r["group"] == "Basic"] == [
        "Attach the REST catalog",
        "SELECT a table by its catalog name",
        "CREATE TABLE",
        "INSERT / append",
        "INSERT ... SELECT",
        "Concurrent append: both kept",
    ]
    for grid in (cap, delta):
        basic = {r["label"] for r in grid["rows"] if r["group"] == "Basic"}
        assert not basic & {
            "DELETE",
            "UPDATE",
            "CREATE TABLE AS SELECT",
            "CREATE OR REPLACE TABLE AS SELECT",
        }
        writes = [r["label"] for r in grid["rows"] if r["group"] == "Writes"]
        assert writes[0] == "CREATE TABLE AS SELECT"
    catalog = [r["label"] for r in delta["rows"] if r["group"] == "Catalog"]
    assert catalog[0] == "Register a Delta table as catalog.schema.table"


def test_engines_and_issues_are_not_header_links_and_issues_is_under_bug_reports():
    groups = rows("GROUPS")
    assert 'id: "engines"' not in groups and 'id: "issues"' not in groups
    assert 'href="#engines">Engines</a>' not in PAGE and 'href="#issues">Issues</a>' not in PAGE
    assert PAGE.index('id="reports"') < PAGE.index('<section class="details" id="issues"')


def test_file_pruning_and_query_plans_are_under_lakehouse():
    assert "subs: [TIMELINE, OVERVIEW, ARCH, ANATOMY, PRUNING, PLANS, ENGINES] }" in PAGE
    assert 'id: "work"' not in rows("GROUPS")


def test_complex_read_write_orchestration_then_in_production_are_the_last_top_tabs():
    """The simple write, then dbt (Orchestration), the way writes run in practice, then results."""
    bar = [line.strip() for line in rows("GROUPS").split("\n") if "bar: false" not in line]
    assert bar[-4].startswith(
        '{ id: "read", title: "Complex read", subs: [SUITES[1], SUITES[2]] },'
    )
    assert bar[-3].startswith('{ id: "write", title: "Write", subs: [SUITES[0]] },')
    orchestration = '{ id: "orchestration", title: "Orchestration", subs: [PROJECT, DBT] },'
    assert bar[-2].startswith(orchestration)
    assert bar[-1].startswith('{ id: "summary", title: "In production", subs: [REAL_WORKLOAD] },')


def test_every_dbt_adapter_a_workload_leg_runs_has_a_link_and_its_strategies():
    import json
    import re

    data = Path(__file__).parent.parent / "docs" / "data" / "workload.json"
    legs = json.loads(data.read_text(encoding="utf-8"))["legs"]
    used = {leg["adapter"].split(" ")[0] for leg in legs.values() if leg.get("adapter")}
    for name in ("DBT_ADAPTER_URL", "DBT_STRATEGIES"):
        block = PAGE[PAGE.index(f"const {name} = {{") :]
        listed = set(re.findall(r'"((?:dbt-|duckrun)[\w-]*)":', block[: block.index("};")]))
        assert used and used <= listed, (name, used - listed)
    assert '<section class="cap rows" id="dbt" hidden></section>' in PAGE


def test_bug_reports_is_a_header_link_next_to_about():
    assert '{ id: "bugs", title: "Bug reports", subs: [REPORTS], bar: false },' in PAGE
    assert (
        '<a class="top-link" id="reports-link" href="#reports">Bug reports</a>'
        '<a class="top-link" id="about-link" href="#about">About</a>'
    ) in PAGE


def test_every_api_column_has_its_colours_and_label():
    from bench.charts import API_DARK, API_LABEL, API_LIGHT

    for key, label in API_LABEL.items():
        assert f"--{key}: {API_LIGHT[key]};" in PAGE, key
        assert f"--{key}: {API_DARK[key]};" in PAGE, key
        assert f'{key}: "{label}"' in PAGE, key


def test_dashboard_drops_tpcds_300_delta_writes_and_delta_workload_legs():
    assert "sfs: [10, 30, 100]," in PAGE
    assert "sfs: [10, 30, 100, 300]" not in PAGE
    assert 'drop: new Set(["trino_iceberg", "starrocks_iceberg"])' in PAGE
    assert "if (suite.drop?.has(r.engine)) continue;" in PAGE
    assert "const DELTA_READ_ONLY = r =>" in PAGE
    assert '.filter(([k]) => k !== "pyiceberg")' in PAGE
    assert 'j.rows.filter(DELTA_READ_ONLY).map(r => ({ ...r, group: "Read" }))' in PAGE
    assert '.filter(([k]) => !["duckrun", "delta_rs"].includes(k))' in PAGE
    assert 'groups: ["Read"]' in PAGE
    assert "Object.entries(j.legs || {}).filter(([k]) => !DELTA_LEGS.has(k))" in PAGE
