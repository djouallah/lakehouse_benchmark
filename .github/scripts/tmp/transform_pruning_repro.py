"""Does a filter on ts prune the files of a day(ts)-partitioned Iceberg table by partition value?

A local SqlCatalog table, one data file per day, written with column statistics on (default) and
off (write.metadata.metrics.default=none). The files of the other days are deleted; a reader that
prunes by the day(ts) partition value still answers. Asked of DuckDB (iceberg_scan) and Polars
(scan_iceberg). No OneLake.
"""

from __future__ import annotations

import datetime as dt
import os

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import LongType, NestedField, TimestampType

WH = "/tmp/wh"
DAYS = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]


def make(cat, name: str, stats: bool):
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "v", LongType(), required=False),
        NestedField(3, "ts", TimestampType(), required=False),
    )
    spec = PartitionSpec(PartitionField(3, 1000, DayTransform(), "ts_day"))
    props = {} if stats else {"write.metadata.metrics.default": "none"}
    tbl = cat.create_table(f"db.{name}", schema=schema, partition_spec=spec, properties=props)
    for n, day in enumerate(DAYS):
        at = dt.datetime.fromisoformat(f"{day}T12:00:00")
        ids = [n * 10 + i for i in (1, 2, 3)]
        tbl.append(
            pa.table(
                {
                    "id": pa.array(ids, pa.int64()),
                    "v": pa.array([i * 10 for i in ids], pa.int64()),
                    "ts": pa.array([at] * 3, pa.timestamp("us")),
                }
            )
        )
    keep = (dt.date(2026, 1, 3) - dt.date(1970, 1, 1)).days
    for task in tbl.scan().plan_files():
        if task.file.partition[0] != keep:
            os.remove(task.file.file_path.removeprefix("file://"))
    return tbl


def ask(label: str, fn) -> None:
    try:
        print(f"  {label}: {fn()}")
    except Exception as exc:  # noqa: BLE001
        print(f"  {label}: FAILS ({type(exc).__name__}: {' '.join(str(exc).split())[:220]})")


def main() -> None:
    import duckdb
    import polars as pl

    os.makedirs(WH, exist_ok=True)
    cat = SqlCatalog("lake", uri=f"sqlite:///{WH}/cat.db", warehouse=f"file://{WH}")
    cat.create_namespace("db")
    con = duckdb.connect()
    con.execute("FORCE INSTALL iceberg FROM core_nightly")
    con.execute("LOAD iceberg")
    print(
        "duckdb",
        duckdb.__version__,
        con.execute(
            "SELECT extension_version FROM duckdb_extensions() WHERE extension_name = 'iceberg'"
        ).fetchone()[0],
        "| polars",
        pl.__version__,
    )
    lo, hi = dt.datetime(2026, 1, 3), dt.datetime(2026, 1, 4)
    for stats in (True, False):
        tbl = make(cat, f"t_stats_{'on' if stats else 'off'}", stats)
        state = "on" if stats else "off"
        print(f"day(ts) table, column statistics {state}, 3 of 4 day files deleted (sum(v) = 660):")
        ask(
            "DuckDB iceberg_scan WHERE ts in 2026-01-03",
            lambda tbl=tbl: con.execute(
                f"SELECT sum(v) FROM iceberg_scan('{tbl.metadata_location}') "
                "WHERE ts >= TIMESTAMP '2026-01-03' AND ts < TIMESTAMP '2026-01-04'"
            ).fetchone()[0],
        )
        ask(
            "Polars scan_iceberg filter ts in 2026-01-03",
            lambda tbl=tbl: (
                pl.scan_iceberg(tbl)
                .filter((pl.col("ts") >= lo) & (pl.col("ts") < hi))
                .select(pl.col("v").sum())
                .collect()
                .item()
            ),
        )


if __name__ == "__main__":
    main()
