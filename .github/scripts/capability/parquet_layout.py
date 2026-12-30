"""Do an engine's Iceberg files suit Power BI? The same table written twice, graded on its footers.

    python parquet_layout.py write <client> <parts dir>      default settings, then the best ones
    python parquet_layout.py measure <parts dir> <results>   grade every table the write parts name
    python parquet_layout.py clean                           drop every table of the namespace

Direct Lake loads each Parquet row group as one VertiPaq segment, so the writer decides what a cold
query costs. The rules, and the measurements behind them, are direct-lake-parquet-layout's
(https://github.com/djouallah/direct-lake-parquet-layout):

    groups      row groups of 1M to 16M rows, Microsoft's band. The recipes aim at 5M.
    dictionary  no data page in another encoding: such a column is encoded again at load
    declared    `encoding_stats` in the footer, the only proof of that without decoding the pages
    sorted      the ORDER BY of the write reaches the files (tuned write only)

DuckDB's `parquet_metadata()` reads the footers, whoever wrote them. No Power BI query is run. The
sessions are the capability probes' own (catalog_capability_<client>.py), as in interop.py.
"""

from __future__ import annotations

import json
import os
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from statistics import median

import interop
from harness import BROKEN, NOOP, REFUSED, SUPPORTED

from bench import auth, scrub
from bench.config import Config

NAMESPACE = "_bench_parquet"
# 28.8M rows and 23 columns: several row groups of 5M rows, and columns with far more than 65,536
# distinct values, where writers drop the dictionary. Its rows are in no date order.
SOURCE = ("DS0010", "store_sales")
KEY = "ss_sold_date_sk"

GROUP_ROWS = 5_000_000  # 2M to 6M measured best, and 28.8M rows leave no small group at the end
LEAST, MOST = 1_000_000, 16 * 1024 * 1024
ENOUGH = 0.9  # of the rows in groups of that size, so the last group of a file may be small
DICTIONARY = {"PLAIN_DICTIONARY", "RLE_DICTIONARY"}

DEFAULT, TUNED, DETOUR = "default", "tuned", "detour"
CHECKS = {
    "groups": "Row groups of 1M to 16M rows",
    "dictionary": "Every column dictionary-encoded",
    "declared": "Dictionaries declared in the footer",
    "sorted": "ORDER BY reaches the files",
}

GIB, MIB = 2**30, 2**20


# --------------------------------------------------------------------------------------------
# the recipes
# --------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Recipe:
    """`run` is SQL, with {t}, {src}, {columns} and {location} filled in, or a function."""

    run: tuple[str, ...] | Callable
    how: str = ""  # the settings, as the site shows them
    # The setting that each check turns on, where the writer has one.
    knobs: dict[str, str] = field(default_factory=dict)


def options(props: dict[str, object]) -> str:
    return ", ".join(f"'{k}' = '{v}'" for k, v in props.items())


def said(props: dict[str, object]) -> str:
    return ", ".join(f"{k} = {v}" for k, v in props.items())


CTAS = "CREATE TABLE {t} AS SELECT * FROM {src}"
ORDERED = f"SELECT * FROM {{src}} ORDER BY {KEY}"
ROWS = "write.parquet.row-group-size-bytes"
DICT = "write.parquet.dict-size-bytes"

DUCKDB = {
    "write.parquet.row-group-size": GROUP_ROWS,
    "write.parquet.row-group-size-bytes": GIB,
    "write.target-file-size-bytes": GIB,
    "write.parquet.page-size-bytes": MIB,
}
ICEBLOOD = {
    ROWS: GIB,
    "write.target-file-size-bytes": GIB,
    DICT: 32 * MIB,
    "iceblood.parquet.delta-encodings": "false",
}
# parquet-mr drops a dictionary that does not pay off on the first page, so that page is large.
SPARK = {
    ROWS: GIB,
    DICT: 64 * MIB,
    "write.parquet.page-size-bytes": 64 * MIB,
    "write.parquet.page-row-limit": 16_000_000,
    "write.target-file-size-bytes": GIB,
}
SAIL = {ROWS: GIB, DICT: 32 * MIB, "write.target-file-size-bytes": GIB}
CHDB = {
    "output_format_parquet_row_group_size": GROUP_ROWS,
    "output_format_parquet_row_group_size_bytes": 2 * GIB,
    "output_format_parquet_max_dictionary_size": 32 * MIB,
}
# Databend writes one file per block, with the Parquet library's defaults: at most 1,048,576 rows.
DATABEND = {"max_block_size": 1024 * 1024, "max_block_bytes": GIB}
PYICEBERG = {
    "write.parquet.row-group-limit": GROUP_ROWS,
    DICT: 32 * MIB,
    "write.target-file-size-bytes": 2 * GIB,
}


def polars_tuned(probe, table: str) -> None:
    import polars as pl

    (
        pl.scan_iceberg(probe.catalog.load_table(SOURCE), storage_options=probe.storage)
        .sort(KEY)
        .sink_iceberg(
            f"{NAMESPACE}.{table}",
            mode="append",
            create_if_not_exists=True,
            catalog=probe.catalog,
            storage_options=probe.storage,
            row_group_size=GROUP_ROWS,
        )
    )


def pyiceberg_default(probe, table: str) -> None:
    source = probe.catalog.load_table(SOURCE)
    target = probe.catalog.create_table((NAMESPACE, table), schema=source.schema())
    target.append(source.scan().to_arrow_batch_reader())


def key_ranges(keys) -> list[tuple]:
    """(from, below) pairs of about GROUP_ROWS rows each over the sorted keys, open at both ends."""
    cuts = sorted({keys[at].as_py() for at in range(GROUP_ROWS, len(keys), GROUP_ROWS)})
    return list(zip([None, *cuts], [*cuts, None], strict=True))


def pyiceberg_tuned(probe, table: str) -> None:
    """Sorted with pyarrow, one range of dates at a time: the whole table is 8 GB in Arrow, and
    sorting it in one piece took a 16 GB runner down (run 52837246700)."""
    import pyarrow as pa
    from pyiceberg.expressions import AlwaysTrue, And, GreaterThanOrEqual, IsNull, LessThan, Or

    source = probe.catalog.load_table(SOURCE)
    target = probe.catalog.create_table(
        (NAMESPACE, table),
        schema=source.schema(),
        properties={k: str(v) for k, v in PYICEBERG.items()},
    )
    keys = source.scan(selected_fields=(KEY,)).to_arrow()[KEY].drop_null().sort()

    def batches():
        for low, below in key_ranges(keys):
            start = AlwaysTrue() if low is None else GreaterThanOrEqual(KEY, low)
            end = AlwaysTrue() if below is None else LessThan(KEY, below)
            rows = And(start, end)
            if below is None:
                rows = Or(rows, IsNull(KEY))
            part = source.scan(row_filter=rows).to_arrow().sort_by(KEY)
            yield from part.to_batches(max_chunksize=500_000)

    first = source.scan(limit=1).to_arrow()
    target.append(pa.RecordBatchReader.from_batches(first.schema, batches()))


RECIPES: dict[str, dict[str, Recipe]] = {
    "duckdb": {
        DEFAULT: Recipe((CTAS,)),
        TUNED: Recipe(
            (
                # With more threads each one writes a sorted share of the whole range of dates.
                "SET threads = 1",
                f"CREATE TABLE {{t}} WITH ({options(DUCKDB)}) AS {ORDERED}",
            ),
            f"threads = 1, {said(DUCKDB)}",
            {"groups": "write.parquet.row-group-size"},
        ),
    },
    "iceblood": {
        DEFAULT: Recipe((CTAS,)),
        TUNED: Recipe(
            (f"CREATE TABLE {{t}} WITH ({options(ICEBLOOD)}) AS {ORDERED}",),
            said(ICEBLOOD),
            {"groups": ROWS, "dictionary": DICT},
        ),
        # Not in the grid: whether COPY, which has more options, is a way round the table's limits.
        DETOUR: Recipe(
            (
                "CREATE TABLE {t} AS SELECT * FROM {src} LIMIT 0",
                f"COPY ({ORDERED}) TO '{{location}}/copied' (FORMAT parquet, "
                f"ROW_GROUP_SIZE {GROUP_ROWS}, DICTIONARY_SIZE_LIMIT {GROUP_ROWS}, "
                f"STRING_DICTIONARY_PAGE_SIZE_LIMIT {32 * MIB}, FILE_SIZE_BYTES '1GB')",
                "CALL system.add_files(table => '{ident}', "
                "source_table => '`parquet`.`{location}/copied`')",
            ),
            f"COPY with ROW_GROUP_SIZE {GROUP_ROWS}, then add_files",
        ),
    },
    "spark": {
        DEFAULT: Recipe(
            ("CREATE TABLE {t} ({columns}) USING iceberg", "INSERT INTO {t} SELECT * FROM {src}")
        ),
        TUNED: Recipe(
            (
                # One file per sorted partition: adaptive execution made 50 of them.
                "SET spark.sql.adaptive.enabled = false",
                "SET spark.sql.shuffle.partitions = 8",
                f"CREATE TABLE {{t}} ({{columns}}) USING iceberg TBLPROPERTIES ({options(SPARK)})",
                f"INSERT INTO {{t}} {ORDERED}",
            ),
            f"spark.sql.adaptive.enabled = false, spark.sql.shuffle.partitions = 8, {said(SPARK)}",
            {"groups": ROWS, "dictionary": DICT},
        ),
    },
    "sail": {
        DEFAULT: Recipe(("CREATE TABLE {t} USING iceberg AS SELECT * FROM {src}",)),
        TUNED: Recipe(
            (
                f"CREATE TABLE {{t}} ({{columns}}) USING iceberg TBLPROPERTIES ({options(SAIL)})",
                # Sail deals the rows out to 4 writers after the ORDER BY. The table's own order is
                # applied after that, so it sorts each file at least.
                f"ALTER TABLE {{t}} WRITE ORDERED BY {KEY}",
                f"INSERT INTO {{t}} {ORDERED}",
            ),
            f"WRITE ORDERED BY {KEY}, {said(SAIL)}",
            {"groups": ROWS, "dictionary": DICT},
        ),
    },
    "chdb": {
        DEFAULT: Recipe((CTAS,)),
        TUNED: Recipe(
            (
                *(f"SET {k} = {v}" for k, v in CHDB.items()),
                f"CREATE TABLE {{t}} AS {ORDERED}",
            ),
            said(CHDB),
            {
                "groups": "output_format_parquet_row_group_size",
                "dictionary": "output_format_parquet_max_dictionary_size",
            },
        ),
    },
    "databend": {
        DEFAULT: Recipe(("CREATE TABLE {t} ENGINE = ICEBERG AS SELECT * FROM {src}",)),
        TUNED: Recipe(
            (
                *(f"SET {k} = {v}" for k, v in DATABEND.items()),
                f"CREATE TABLE {{t}} ENGINE = ICEBERG AS {ORDERED}",
            ),
            f"{said(DATABEND)} (no Parquet setting for Iceberg writes)",
            {"groups": "max_block_size"},
        ),
    },
    "polars": {
        DEFAULT: Recipe((CTAS,)),
        TUNED: Recipe(
            polars_tuned,
            f"sort, then sink_iceberg(row_group_size={GROUP_ROWS})",
            {"groups": "row_group_size"},
        ),
    },
    "pyiceberg": {
        DEFAULT: Recipe(pyiceberg_default),
        TUNED: Recipe(
            pyiceberg_tuned,
            f"sorted with pyarrow, a range of dates at a time; {said(PYICEBERG)}",
            {"groups": "write.parquet.row-group-limit", "dictionary": DICT},
        ),
    },
}


# --------------------------------------------------------------------------------------------
# write
# --------------------------------------------------------------------------------------------


def named(probe, namespace: str, table: str) -> str:
    """`table` in the engine's spelling; chDB's `t` takes no namespace."""
    kept, probe.ns = probe.ns, namespace
    try:
        return probe.t(table)
    finally:
        probe.ns = kept


def follow(probe, catalog, recipe: Recipe, table: str) -> None:
    if callable(recipe.run):
        recipe.run(probe, table)
        return
    names = {
        "t": named(probe, NAMESPACE, table),
        "src": named(probe, *SOURCE),
        "ident": f"{NAMESPACE}.{table}",
    }
    for statement in recipe.run:
        if "{columns}" in statement:
            fields = catalog.load_table(SOURCE).schema().fields
            names["columns"] = ", ".join(f"{f.name} {f.field_type}" for f in fields)
        if "{location}" in statement:
            names["location"] = catalog.load_table((NAMESPACE, table)).location().rstrip("/")
        probe.sql(statement.format(**names))


def write(client: str, parts: Path) -> int:
    path = parts / f"write_{client}.json"
    part = {"client": client, "version": "", "tables": {}, "created": []}
    try:
        engine, part["version"] = interop.connect(client, NAMESPACE)
        probe = engine.probe
        catalog = auth.catalog(probe.cfg)
        for variant, recipe in RECIPES[client].items():
            table = probe.name(variant)
            part["created"].append(table)
            # Saved before the write: the kernel may kill the process, and the part then says so.
            entry = {"table": table, "how": recipe.how, "error": "the engine died in this write"}
            part["tables"][variant] = entry
            interop.save(path, part)
            start = time.perf_counter()
            try:
                follow(probe, catalog, recipe, table)
                entry["error"] = ""
            except Exception as exc:  # noqa: BLE001 - what the engine cannot write is the answer
                entry["error"] = interop.one_line(scrub.scrub_exc(exc, 2000), 600)
            entry["seconds"] = round(time.perf_counter() - start, 1)
            scrub.safe_print(f"{client}/{variant}: {entry['error'] or 'written'}")
    except Exception as exc:  # noqa: BLE001 - the part says why nothing was written
        part["error"] = interop.one_line(scrub.scrub_exc(exc, 2000), 600)
        print(f"::error::{client} could not write: {part['error']}")
        return 1
    finally:
        interop.save(path, part)
    return 0


# --------------------------------------------------------------------------------------------
# the footers
# --------------------------------------------------------------------------------------------

CHUNKS = """
SELECT file_name, row_group_id, row_group_num_rows, path_in_schema, encodings,
       to_json(encoding_stats), dictionary_page_offset, num_values, stats_null_count,
       coalesce(stats_min_value, stats_min), coalesce(stats_max_value, stats_max)
FROM parquet_metadata({files})
ORDER BY file_name, row_group_id, column_id
"""
# Rows below the one before them in their file. Nulls may come first or last.
DESCENTS = f"""
SELECT count(*) FILTER (k < before) FROM (
    SELECT k, lag(k) OVER (PARTITION BY filename ORDER BY file_row_number) AS before
    FROM (SELECT {KEY} AS k, filename, file_row_number
          FROM read_parquet({{files}}, filename = true, file_row_number = true))
    WHERE k IS NOT NULL)
"""


def other_encodings(encodings: str, stats: str | None, dictionary_page) -> set[str]:
    """The encodings of a chunk's data pages that are not a dictionary's.

    Without `encoding_stats` only the list of encodings is left, where PLAIN may be the dictionary
    page's own. So a chunk with a dictionary page counts as encoded unless a DELTA one is listed.
    """
    pages = json.loads(stats) if stats else []
    if pages:
        return {
            p["encoding"]
            for p in pages
            if p["page_type"].startswith("DATA_PAGE")
            and p["count"]
            and p["encoding"] not in DICTIONARY
        }
    listed = {e.strip() for e in (encodings or "").split(",")} - DICTIONARY - {"RLE", "BIT_PACKED"}
    return listed - {"PLAIN"} if dictionary_page is not None else listed or {"PLAIN"}


def layout(chunks: list[tuple], descents: int | None = None) -> dict:
    """What the footers say, from CHUNKS' rows."""
    groups: dict[tuple, int] = {}
    columns: dict[str, dict] = {}
    ranges: list[tuple[int, int]] = []
    unranged = 0
    for file, group, rows, name, encodings, stats, page, values, nulls, low, high in chunks:
        groups[file, group] = rows
        column = columns.setdefault(name, {"chunks": 0, "other": 0, "undeclared": 0, "as": []})
        column["chunks"] += 1
        empty = values is not None and values == nulls
        other = set() if empty else other_encodings(encodings, stats, page)
        column["other"] += bool(other)
        column["as"] = sorted({*column["as"], *other})
        column["undeclared"] += not stats or stats == "[]"
        if name == KEY and not empty:
            if low is None or high is None:
                unranged += 1
            else:
                ranges.append((low, high))
    ranges.sort()
    out = {
        "files": len({file for file, _ in groups}),
        "groups": list(groups.values()),
        "columns": columns,
        "overlaps": sum(b[0] < a[1] for a, b in zip(ranges, ranges[1:], strict=False)),
        "unranged": unranged,
    }
    return out if descents is None else {**out, "descents": descents}


def count(rows: float) -> str:
    return f"{rows / 1e6:.1f}M" if rows >= 1e6 else f"{rows:,.0f}"


def order_lost(found: dict) -> bool:
    """Row groups may lie in any order in a file, so each may start below the end of the last."""
    return found["descents"] >= len(found["groups"])


def grade(check: str, found: dict) -> tuple[bool, float, str]:
    """(passes, how much of it is right, the reading) of one check."""
    groups, columns = found["groups"], found["columns"]
    if check == "groups":
        share = sum(n for n in groups if LEAST <= n <= MOST) / sum(groups)
        spread = (
            f"{count(median(groups))} rows each (median)" if len(groups) > 1 else count(groups[0])
        )
        return share >= ENOUGH, share, f"{len(groups)} row groups, {spread}"
    if check == "dictionary":
        bad = {n: c for n, c in columns.items() if c["other"]}
        share = 1 - sum(c["other"] for c in bad.values()) / sum(
            c["chunks"] for c in columns.values()
        )
        said_ = f"{len(columns) - len(bad)} of {len(columns)} columns in every row group"
        if bad:
            worst = sorted(bad, key=lambda n: -bad[n]["other"])[:3]
            said_ += "; not " + ", ".join(
                f"{n} ({'/'.join(bad[n]['as'])} in {bad[n]['other']} of {bad[n]['chunks']})"
                for n in worst
            )
        return not bad, share, said_
    if check == "declared":
        missing = sum(c["undeclared"] for c in columns.values())
        total = sum(c["chunks"] for c in columns.values())
        return (
            not missing,
            1 - missing / total,
            f"encoding_stats on {total - missing} of {total} chunks",
        )
    if found["unranged"]:
        return False, 0.0, f"{found['unranged']} row groups without min and max of {KEY}"
    said_ = f"{found['overlaps']} of {len(groups)} row groups overlap the next one in {KEY}"
    if lost := order_lost(found):
        said_ += f"; {found['descents']:,} rows out of order"
    elif found["overlaps"]:
        said_ += "; rows are in order inside each one"
    return not found["overlaps"] and not lost, 0.0, said_


def outcome(check: str, variant: str, recipe: Recipe, found: dict, before: dict | None):
    """(outcome, reading) of one cell. A setting that was taken and changed nothing is a no-op."""
    passes, share, reading = grade(check, found)
    if passes:
        return SUPPORTED, reading
    if check == "sorted":
        return NOOP if order_lost(found) else REFUSED, reading
    tried = variant == TUNED and check in recipe.knobs and before
    if tried and share <= grade(check, before)[1] + 0.01:
        return NOOP, f"{reading}; {recipe.knobs[check]} changed nothing"
    return REFUSED, reading


def rows_for(client: str, part: dict | None, layouts: dict[str, dict]) -> list[dict]:
    """The grid's rows of one client, in the capability probes' shape."""
    out = []
    for variant in (DEFAULT, TUNED):
        recipe = RECIPES[client][variant]
        entry = (part or {}).get("tables", {}).get(variant)
        for check in CHECKS:
            if check == "sorted" and variant == DEFAULT:
                continue
            found = layouts.get(variant, {})
            if entry is None:
                result = BROKEN, (part or {}).get("error") or "the write job left no result"
            elif entry["error"]:
                result = REFUSED, f"not written: {entry['error']}"
            elif found.get("error"):
                result = BROKEN, found["error"]
            else:
                before = layouts.get(DEFAULT)
                before = before if before and not before.get("error") else None
                result = outcome(check, variant, recipe, found, before)
            how = f". Settings: {recipe.how}" if recipe.how else ""
            out.append(
                {
                    "key": f"{variant}_{check}",
                    "group": variant,
                    "question": CHECKS[check],
                    "outcome": result[0],
                    "detail": f"{result[1]}{how}",
                }
            )
    return out


# --------------------------------------------------------------------------------------------
# measure
# --------------------------------------------------------------------------------------------


def read_layout(conn, catalog, table: str, expected: int) -> dict:
    tasks = catalog.load_table((NAMESPACE, table)).scan().plan_files()
    files = sorted(
        {
            t.file.file_path.replace("abfs://", "abfss://"): t.file.file_size_in_bytes
            for t in tasks
        }.items()
    )
    if not files:
        return {"error": "the table has no data file"}
    listed = "[" + ", ".join(f"'{path}'" for path, _ in files) + "]"
    chunks = conn.execute(CHUNKS.format(files=listed)).fetchall()
    descents = conn.execute(DESCENTS.format(files=listed)).fetchone()[0]
    found = {"bytes": sum(size for _, size in files), **layout(chunks, descents)}
    if sum(found["groups"]) != expected:
        found["error"] = f"{sum(found['groups']):,} rows written, not {expected:,}"
    return found


def measure(parts: Path, results: Path) -> int:
    from bench.capability.engines.duckdb_iceberg import attach, connect
    from bench.etl.iceberg import total_records

    cfg = Config.from_env()
    catalog = auth.catalog(cfg)
    expected = total_records(catalog.load_table(SOURCE))
    conn = connect()
    attach(conn, cfg, auth.onelake_token())
    lines = [
        f"## Parquet for Power BI: {expected:,} rows of {'.'.join(SOURCE)}",
        "",
        "| Client | Write | Check | Result | Reading |",
        "|---|---|---|---|---|",
    ]
    for client, part in interop.load(parts, "write").items():
        layouts = {}
        for variant, entry in part["tables"].items():
            if entry["error"]:
                continue
            try:
                layouts[variant] = read_layout(conn, catalog, entry["table"], expected)
            except Exception as exc:  # noqa: BLE001 - one unreadable table is one client's result
                layouts[variant] = {"error": interop.one_line(scrub.scrub_exc(exc, 2000), 600)}
        rows = rows_for(client, part, layouts)
        writes = {
            variant: {k: entry.get(k) for k in ("how", "error", "seconds")}
            | {"layout": layouts.get(variant)}
            for variant, entry in part["tables"].items()
        }
        interop.save(
            results / f"{client}.json",
            {
                "engine": client,
                "version": part["version"],
                "rows": rows,
                "writes": writes,
                **interop.this_run(),
            },
        )
        lines += [
            f"| {client} | {r['group']} | {r['question']} | {r['outcome']} | {r['detail']} |"
            for r in rows
        ]
        if detour := part["tables"].get(DETOUR):
            found = layouts.get(DETOUR) or {}
            readings = [detour["error"] or found.get("error", "")]
            if not any(readings):
                readings = [grade(check, found)[2] for check in CHECKS]
            lines.append(f"| {client} | {DETOUR} | {detour['how']} | | {'; '.join(readings)} |")
    text = "\n".join(lines) + "\n"
    scrub.safe_print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as handle:
            handle.write(scrub.scrub(text))
    return 0


def clean() -> int:
    """Every table here, not only those a part names: a write that takes its runner down leaves no
    part. The workflow's concurrency group keeps two runs from sharing the namespace."""
    catalog = auth.catalog(Config.from_env())
    for name in catalog.list_tables(NAMESPACE):
        try:
            catalog.purge_table(name)
            scrub.safe_print(f"dropped {name[-1]}")
        except Exception as exc:  # noqa: BLE001 - teardown is best effort
            scrub.safe_print(f"left {name[-1]}: {interop.one_line(scrub.scrub_exc(exc), 160)}")
    return 0


def main(argv: list[str]) -> int:
    match argv:
        case ["write", client, parts] if client in RECIPES:
            return write(client, Path(parts))
        case ["measure", parts, results]:
            return measure(Path(parts), Path(results))
        case ["clean"]:
            return clean()
    raise SystemExit(__doc__)


if __name__ == "__main__":
    code = main(sys.argv[1:])
    sys.stdout.flush()
    sys.stderr.flush()
    # Sail's gRPC threads and a Spark JVM outlive main and would hold the job open.
    os._exit(code)
