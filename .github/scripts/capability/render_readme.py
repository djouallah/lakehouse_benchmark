"""Write the site's docs/data/capability.json (the Iceberg support tab) from
results/capability/*.json. Every byte is generated; capability.yml's publish job runs this after
the probes and commits it together with the results.

A results file is what one probe script saved (Report.save, or isolation_duckdb's own): the
engine, its version, the CI run, the date, and one row per probe with the probe's method name
as `key`. A row of the capability table names, per engine, the probe keys it is read from: yes
only if every one of them is yes, otherwise the worst outcome, with a note quoting what came back.

    python .github/scripts/capability/render_readme.py [results-dir] [site-json]
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

# Every engine with a probe. The site's columns are NOT this order: site_matrix sorts them by
# supported cells, most first, and a tie keeps the order here.
# Every engine is asked in SQL, Polars included (its SQLContext with register_catalog): no engine is
# credited for a library call beside its SQL. pyiceberg and iceberg-go are the libraries, columns
# of their own, asked through their API (catalog_capability_pyiceberg.py and _iceberg_go.py).
ENGINES = (
    "spark",
    "sail",
    "trino",
    "starrocks",
    "duckdb",
    "polars",
    "chdb",
    "databend",
    "pyiceberg",
    "iceberg_go",
)
SQL = ENGINES
# The engines asked the DDL and row-level probes that chDB has no statement for.
FULL_SQL = (
    "spark",
    "trino",
    "duckdb",
    "sail",
    "polars",
    "databend",
    "starrocks",
    "pyiceberg",
    "iceberg_go",
)

# (row label, {engine: probe keys}); an engine missing from the dict has no such operation.
ROWS = [
    # The session probe: the engine reaches the REST catalog, the way it attaches one (DuckDB's
    # ATTACH, Trino's CREATE CATALOG, Spark's and Sail's catalog config, Polars' register_catalog).
    ("Attach the REST catalog", {e: ["session"] for e in ENGINES}),
    # pyiceberg creates and seeds the table; the engine reads it back by its catalog name.
    ("SELECT a table by its catalog name", {e: ["select_table"] for e in ENGINES}),
    ("CREATE TABLE", {e: ["create_table"] for e in FULL_SQL}),
    ("CREATE TABLE AS SELECT", {e: ["ctas"] for e in SQL}),
    ("CREATE TABLE IF NOT EXISTS, existing table", {e: ["create_if_not_exists"] for e in SQL}),
    (
        "INSERT / append",
        {
            "spark": ["insert_into"],
            "trino": ["insert_into"],
            "databend": ["insert_into"],
            "starrocks": ["insert_into"],
            "polars": ["insert_into"],
            "pyiceberg": ["insert_into"],
            "duckdb": ["insert_values"],
            "sail": ["insert_into"],
        },
    ),
    ("INSERT ... SELECT", {e: ["insert_select"] for e in FULL_SQL}),
    ("DELETE", {e: ["delete_from"] for e in FULL_SQL}),
    ("UPDATE", {e: ["update"] for e in FULL_SQL}),
    # The upsert. Spark and Sail ask it of a merge-on-read table; chDB has no MERGE statement.
    (
        "MERGE with two actions (UPDATE + INSERT)",
        {
            "spark": ["merge_mor"],
            "trino": ["merge_upsert"],
            "databend": ["merge_upsert"],
            "starrocks": ["merge_upsert"],
            "duckdb": ["merge_upsert"],
            "sail": ["merge_mor"],
            "chdb": ["merge_into"],
            "polars": ["merge_upsert"],
            "pyiceberg": ["merge_upsert"],
        },
    ),
    (
        "INSERT OVERWRITE, whole table",
        {
            "spark": ["insert_overwrite"],
            "trino": ["insert_overwrite"],
            "databend": ["insert_overwrite"],
            "starrocks": ["insert_overwrite"],
            "duckdb": ["insert_overwrite"],
            "sail": ["insert_overwrite"],
            "chdb": ["insert_overwrite"],
            "polars": ["insert_overwrite"],
            "pyiceberg": ["insert_overwrite"],
        },
    ),
    # One day into a date-partitioned table: only that day is replaced, the others kept --
    # Iceberg's dynamic overwrite (harness.partition_overwrite_check).
    ("INSERT OVERWRITE of one partition", {e: ["partition_overwrite"] for e in ENGINES}),
    # Two batch rows for one key: the MERGE must fail with the table unchanged; applying one
    # of them silently is wrong data (harness.merge_duplicates).
    (
        "MERGE with duplicate keys in the batch fails",
        {e: ["merge_duplicate_keys"] for e in ENGINES},
    ),
    ("TRUNCATE", {e: ["truncate"] for e in FULL_SQL}),
    # The same table (its uuid kept) holding only the new rows; a drop and a fresh create is a no.
    # Asked of every engine whatever the catalog answers.
    ("CREATE OR REPLACE TABLE ... AS", {e: ["create_or_replace"] for e in ENGINES}),
    (
        "Partitioned table",
        {
            "spark": ["partitioned"],
            "trino": ["partitioned"],
            "databend": ["partitioned"],
            "starrocks": ["partitioned"],
            "polars": ["partitioned"],
            "pyiceberg": ["partitioned"],
            "duckdb": ["create_partitioned"],
            "sail": ["partitioned"],
        },
    ),
    ("Partition transform: bucket", {e: ["partition_bucket"] for e in ENGINES}),
    ("Partition transform: truncate", {e: ["partition_truncate"] for e in ENGINES}),
    (
        "Partition transforms: year / month / day / hour",
        {e: ["partition_temporal"] for e in ENGINES},
    ),
    (
        "Types: decimal, date, timestamp, timestamptz, uuid, binary",
        {e: ["types_scalar"] for e in ENGINES},
    ),
    ("Nested types: struct, list, map", {e: ["types_nested"] for e in ENGINES}),
    (
        "Add column",
        {e: ["add_column"] for e in SQL},
    ),
    ("Drop column", {e: ["drop_column"] for e in SQL}),
    ("Rename column", {e: ["rename_column"] for e in SQL}),
    ("Type promotion (int → long)", {e: ["type_promotion"] for e in ENGINES}),
    ("Partition evolution", {e: ["partition_evolution"] for e in SQL}),
    (
        "Write after partition evolution",
        {e: ["write_after_evolution"] for e in ENGINES},
    ),
    ("Set table property", {e: ["set_property"] for e in SQL}),
    (
        "Sort order evolution",
        {
            "spark": ["sort_order"],
            "trino": ["sort_order"],
            "databend": ["sort_order"],
            "starrocks": ["sort_order"],
            "duckdb": ["create_sorted"],
            "sail": ["sort_order"],
            "polars": ["sort_order"],
            "pyiceberg": ["sort_order"],
        },
    ),
    ("Time travel", {e: ["time_travel"] for e in ENGINES}),
    (
        "Metadata tables",
        {
            "spark": ["metadata_tables"],
            "trino": ["metadata_tables"],
            "databend": ["metadata_tables"],
            "starrocks": ["metadata_tables"],
            "duckdb": ["metadata_snapshots", "metadata_files"],
            "sail": ["metadata_tables"],
            "polars": ["metadata_tables"],
            "pyiceberg": ["metadata_tables"],
        },
    ),
    # pyiceberg writes four data files with known min/max bounds, then deletes some of them from
    # storage and keeps the metadata. A right answer means the engine never opened them.
    ("File pruning from min/max in the metadata", {e: ["file_pruning"] for e in ENGINES}),
    ("MAX from the metadata, no data file read", {e: ["max_from_metadata"] for e in ENGINES}),
    (
        "COUNT(*) from the metadata, no data file read",
        {e: ["count_from_metadata"] for e in ENGINES},
    ),
    # day(ts) partitions, files written with no column statistics: only the partition value can
    # skip the other days' files, deleted first (harness.remove_files_except_day).
    ("File pruning through a partition transform", {e: ["transform_pruning"] for e in ENGINES}),
    # A table whose deletes are merge-on-read position delete files Spark wrote (harness.MOR_TABLE).
    ("Read another engine's position deletes", {e: ["read_mor_deletes"] for e in ENGINES}),
    # An upsert after the data files its keys cannot match are deleted (harness.MERGE_ONE /
    # MERGE_GAP). The gap case is a daily file merged with a backlog: pruning by the batch's
    # min/max alone reads every file in between and fails.
    ("MERGE pruning: keys in one data file", {e: ["merge_pruning"] for e in ENGINES}),
    ("MERGE pruning: keys with a gap", {e: ["merge_pruning_gap"] for e in ENGINES}),
    # The same files as one day each of a table partitioned by DATE d, merged ON id AND d: a
    # batch of one day, and late data (an old day with today's).
    ("MERGE pruning: partitioned table, one day", {e: ["merge_partition"] for e in ENGINES}),
    (
        "MERGE pruning: partitioned table, late data",
        {e: ["merge_partition_late"] for e in ENGINES},
    ),
    # The late-data MERGE with the batch's days also in ON as literals, as production jobs
    # write it: the scoping an engine needs when it does not prune on the batch's values.
    (
        "MERGE pruning: partitioned table, days as literals in ON",
        {e: ["merge_partition_scoped"] for e in ENGINES},
    ),
    ("Compaction", {e: ["rewrite_data_files"] for e in FULL_SQL}),
    ("Rewrite manifests", {e: ["rewrite_manifests"] for e in SQL}),
    ("Add existing Parquet files", {e: ["add_files"] for e in SQL}),
    ("Expire snapshots", {e: ["expire_snapshots"] for e in ENGINES}),
    # The same expiry on a table pyiceberg wrote (seed, overwrite, append): every file only the
    # expired snapshots reached is gone from storage after, and the rows unchanged
    # (harness.expired_files_probe).
    ("Delete expired files", {e: ["expire_deletes_files"] for e in ENGINES}),
    # A Parquet file in the table's data directory that no snapshot references
    # (harness.stage_orphan): gone from storage after, and the rows unchanged.
    ("Remove orphan files (VACUUM)", {e: ["remove_orphan_files"] for e in ENGINES}),
    ("Create branch", {e: ["create_branch"] for e in SQL}),
    ("Create tag", {e: ["create_tag"] for e in FULL_SQL}),
    # Write-audit-publish: pyiceberg branches the table at its head, the engine writes to the
    # branch only; the branch holds the change and main does not move (harness.branch_check).
    ("Write to a branch: INSERT", {e: ["branch_insert"] for e in ENGINES}),
    ("Write to a branch: DELETE", {e: ["branch_delete"] for e in ENGINES}),
    ("Write to a branch: MERGE", {e: ["branch_merge"] for e in ENGINES}),
    (
        "Drop table with purge",
        {
            "spark": ["drop_purge"],
            "trino": ["drop_purge"],
            "databend": ["drop_purge"],
            "starrocks": ["drop_purge"],
            "duckdb": ["drop_table"],
            "sail": ["drop_purge"],
            "polars": ["drop_purge"],
            "pyiceberg": ["drop_purge"],
        },
    ),
    (
        "Create namespace",
        {
            "spark": ["namespace_create"],
            "trino": ["namespace_create"],
            "databend": ["namespace_create"],
            "starrocks": ["namespace_create"],
            "duckdb": ["create_schema"],
            "sail": ["namespace_create"],
            "chdb": ["namespace_create"],
            "polars": ["namespace_create"],
            "pyiceberg": ["namespace_create"],
        },
    ),
    (
        "Drop namespace",
        {
            "spark": ["namespace_drop"],
            "trino": ["namespace_drop"],
            "databend": ["namespace_drop"],
            "starrocks": ["namespace_drop"],
            "duckdb": ["drop_schema"],
            "sail": ["namespace_drop"],
            "chdb": ["namespace_drop"],
            "polars": ["namespace_drop"],
            "pyiceberg": ["namespace_drop"],
        },
    ),
    ("CREATE SCHEMA IF NOT EXISTS, existing schema", {e: ["namespace_existing"] for e in SQL}),
    # The engine's own listing (SHOW TABLES / SHOW SCHEMAS; the libraries' list calls) must name
    # harness.LISTED_TABLE and the probe namespace: an empty answer with no error is a no.
    ("List tables in a namespace", {e: ["list_tables"] for e in ENGINES}),
    ("List namespaces", {e: ["list_namespaces"] for e in ENGINES}),
    # Writer B (pyiceberg) commits between the engine's read and its commit
    # (bench/capability/race.py).
    # DuckDB's cells are its isolation run's, at Iceberg's default level.
    ("Concurrent append: both kept", {e: ["race_append"] for e in ENGINES}),
    (
        "Concurrent writer: DELETE loses nothing",
        {e: ["race_delete"] for e in SQL},
    ),
    ("Concurrent writer: UPDATE loses nothing", {e: ["race_update"] for e in SQL}),
]

# chDB's probe keys where they differ from the row's shared name; the rows built over ENGINES
# already ask chDB the shared one. chDB's UPDATE is `ALTER TABLE ... UPDATE`.
CHDB = {
    "CREATE TABLE": ["create_table"],
    "INSERT / append": ["insert_into"],
    "INSERT ... SELECT": ["insert_select"],
    "DELETE": ["delete_from", "alter_delete"],
    "UPDATE": ["alter_update"],
    "TRUNCATE": ["truncate"],
    "Partitioned table": ["partitioned"],
    "Sort order evolution": ["sort_order_evolution"],
    "Metadata tables": ["metadata_tables"],
    "Compaction": ["compaction"],
    "Create tag": ["create_tag"],
    "Drop table with purge": ["drop_table"],
}
for _label, _sources in ROWS:
    if _label in CHDB:
        _sources["chdb"] = CHDB[_label]
    # iceberg-go's probes are pyiceberg's, by the same keys (IcebergGoCapability subclasses it).
    _sources.setdefault("iceberg_go", _sources["pyiceberg"])

# THE SITE'S GRID (docs/data/capability.json, the Iceberg support tab): every row of ROWS, grouped.
GROUPS = {
    # Basic is the minimum to use the format at all: attach the catalog, create a table, read
    # it, append to it safely. The Delta grid (render_delta.py) uses the same groups.
    "Basic": [
        "Attach the REST catalog",
        "SELECT a table by its catalog name",
        "CREATE TABLE",
        "INSERT / append",
        "INSERT ... SELECT",
        "Concurrent append: both kept",
    ],
    # Writing a table from a query, and changing rows that are already there.
    "Writes": [
        "CREATE TABLE AS SELECT",
        "DELETE",
        "Read another engine's position deletes",
        "UPDATE",
        "MERGE with two actions (UPDATE + INSERT)",
        "INSERT OVERWRITE, whole table",
        "INSERT OVERWRITE of one partition",
        "MERGE with duplicate keys in the batch fails",
        "CREATE OR REPLACE TABLE ... AS",
        "TRUNCATE",
        "Add existing Parquet files",
        "Concurrent writer: DELETE loses nothing",
        "Concurrent writer: UPDATE loses nothing",
    ],
    "Catalog": [
        "Create namespace",
        "Drop namespace",
        "CREATE SCHEMA IF NOT EXISTS, existing schema",
        "List tables in a namespace",
        "List namespaces",
        "CREATE TABLE IF NOT EXISTS, existing table",
        "Drop table with purge",
    ],
    "Partitions & types": [
        "Partitioned table",
        "Partition transform: bucket",
        "Partition transform: truncate",
        "Partition transforms: year / month / day / hour",
        "Types: decimal, date, timestamp, timestamptz, uuid, binary",
        "Nested types: struct, list, map",
    ],
    "Schema": [
        "Add column",
        "Drop column",
        "Rename column",
        "Type promotion (int → long)",
        "Partition evolution",
        "Write after partition evolution",
        "Set table property",
        "Sort order evolution",
    ],
    "Reads & history": [
        "File pruning from min/max in the metadata",
        "MAX from the metadata, no data file read",
        "COUNT(*) from the metadata, no data file read",
        "File pruning through a partition transform",
        "MERGE pruning: keys in one data file",
        "MERGE pruning: keys with a gap",
        "MERGE pruning: partitioned table, one day",
        "MERGE pruning: partitioned table, late data",
        "MERGE pruning: partitioned table, days as literals in ON",
        "Time travel",
        "Metadata tables",
        "Create branch",
        "Create tag",
        "Write to a branch: INSERT",
        "Write to a branch: DELETE",
        "Write to a branch: MERGE",
    ],
    "Maintenance": [
        "Compaction",
        "Rewrite manifests",
        "Expire snapshots",
        "Delete expired files",
        "Remove orphan files (VACUUM)",
    ],
}
# The site's engine keys, which are lakehouse_benchmark's.
SITE_KEY = {
    "spark": "pyspark_iceberg",
    "trino": "trino_iceberg",
    "databend": "databend_iceberg",
    "starrocks": "starrocks_iceberg",
    "polars": "polars_iceberg",
    "duckdb": "duckdb_iceberg",
    "sail": "lakesail_iceberg",
    "chdb": "chdb_iceberg",
    "pyiceberg": "pyiceberg",
    "iceberg_go": "iceberg_go",
}

# Worst first: the cell shows the worst outcome among the row's probes.
SEVERITY = ["broken", "no", "no-op", "skipped", "supported"]


def load(results: Path) -> dict:
    found = {}
    for path in sorted(results.glob("*.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        found[data["engine"]] = data
    return found


# A statement that runs but does not do what the row means is a no: (row label, what the reading
# says) -> why. TRUNCATE means metadata-only. It comes from the reading, so it goes when the engine
# fixes it.
FALLS_SHORT = {
    ("TRUNCATE", "NOT metadata-only"): (
        "Runs, but not as a metadata operation. The data files stay, and a delete file is written "
        "for them: slower than dropping the files, and every reader then has to apply the deletes."
    ),
}


# A no the catalog decides, where the reading's own message does not say why: (row label, engine)
# -> why, shown in place of the quoted detail while the cell is a no. Spark's CTAS is an atomic
# staged create, refused with a bare 400 "Malformed request".
CATALOG_NO = {
    ("CREATE TABLE AS SELECT", "spark"): (
        "the OneLake catalog does not support staged create, which Spark's CTAS uses."
    ),
    ("CREATE TABLE AS SELECT", "pyiceberg"): (
        "the OneLake catalog does not support staged create, which create_table_transaction uses."
    ),
}


def falls_short(rows: dict, keys: list[str], label: str) -> str:
    """Why one engine's yes on one row is really a no, or '' when it is a yes."""
    details = " ".join(str(rows[k]["detail"]) for k in keys if k in rows)
    return next(
        (why for (row, said), why in FALLS_SHORT.items() if row == label and said in details), ""
    )


def cell(rows: dict, keys: list[str]) -> tuple[str, list[dict]]:
    """(outcome, the rows that made it not a yes) for one engine's probes of one table row."""
    picked = [rows[k] for k in keys if k in rows]
    if not picked:
        return "skipped", []
    worst = min(picked, key=lambda r: SEVERITY.index(r["outcome"]))["outcome"]
    return worst, [r for r in picked if r["outcome"] != "supported"]


_MESSAGE = re.compile(r'"message"\s*:\s*"([^"]+)"')
_STATUS = re.compile(r"\b([45]\d\d)\b")


def _one_line(text: str, limit: int = 300) -> str:
    """One line of what came back. A catalog error is quoted by its own status and message,
    which a client wraps in a long prefix that would otherwise eat the whole limit."""
    flat = " ".join(str(text).split()).replace("|", "/")
    message = _MESSAGE.search(flat)
    if message:
        status = _STATUS.search(flat)
        flat = (f"{status.group(1)} " if status else "") + message.group(1)
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def by_engine(data: dict) -> tuple[list[str], dict]:
    """The engines with a reading, and each one's rows by probe key. DuckDB's column also carries
    its isolation run's rows."""
    engines = [e for e in ENGINES if e in data]
    by_key = {e: {r["key"]: r for r in data[e]["rows"]} for e in engines}
    if "duckdb" in by_key:
        isolation_rows = data.get("duckdb_isolation", {}).get("rows", [])
        by_key["duckdb"].update({r["key"]: r for r in isolation_rows})
    return engines, by_key


def site_matrix(data: dict) -> dict:
    """The capability grid for the site, grouped. Each cell is
    {"o": outcome, "n": what came back}."""
    engines, by_key = by_engine(data)
    sources = dict(ROWS)
    rows = []
    for group, labels in GROUPS.items():
        for label in labels:
            cells = {}
            for e in engines:
                # Every engine is asked every row: a cell either works, or is a no or a no-op.
                if e not in sources[label]:
                    raise KeyError(f"row {label!r} names no probe for {e}")
                outcome, why = cell(by_key[e], sources[label][e])
                note = "; ".join(_one_line(r["detail"], 220) for r in why)
                if outcome == "supported" and (
                    short := falls_short(by_key[e], sources[label][e], label)
                ):
                    outcome, note = "no", short
                elif outcome == "no" and (label, e) in CATALOG_NO:
                    note = CATALOG_NO[(label, e)]
                cells[SITE_KEY[e]] = {"o": outcome, **({"n": note} if note else {})}
            rows.append({"group": group, "label": label, "cells": cells})
    # The columns by supported cells, most first; sorted() is stable, so a tie keeps ENGINES' order.
    engines = sorted(
        engines,
        key=lambda e: -sum(r["cells"][SITE_KEY[e]]["o"] == "supported" for r in rows),
    )
    for r in rows:
        r["cells"] = {SITE_KEY[e]: r["cells"][SITE_KEY[e]] for e in engines}
    return {
        "engines": {
            SITE_KEY[e]: {
                "version": data[e]["version"],
                "run": data[e]["run"],
                "url": data[e]["url"],
                "date": data[e]["date"],
            }
            for e in engines
        },
        "groups": list(GROUPS),
        "rows": rows,
    }


def main() -> int:
    results = Path(sys.argv[1] if len(sys.argv) > 1 else "results/capability")
    site = Path(sys.argv[2] if len(sys.argv) > 2 else "docs/data/capability.json")
    data = load(results)
    site.parent.mkdir(parents=True, exist_ok=True)
    site.write_text(
        json.dumps(site_matrix(data), ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    print(f"wrote {site} from {', '.join(sorted(data))}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
