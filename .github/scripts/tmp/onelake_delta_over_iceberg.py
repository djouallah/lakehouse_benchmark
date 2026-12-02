"""Can a Delta writer write to an Iceberg table's folder on OneLake?

OneLake keeps a Delta view of each Iceberg table in <table>/_delta_log/, and refused a DELETE
there ("Only read operations are allowed on the given path", StarRocks/starrocks#85330). This
asks whether it also refuses a Delta commit: pyiceberg makes a fresh Iceberg table, the script
waits for OneLake to add _delta_log/, then delta-rs appends and overwrites, and pyiceberg reads
the Iceberg table back. The table is purged at the end.
"""

from __future__ import annotations

import time

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField

from bench import auth
from bench.config import Config

NS = "_bench_capability"
NAME = f"delta_over_iceberg_{int(time.time())}"
WAIT_SECONDS = 1800


def one_line(exc: BaseException) -> str:
    return " ".join(f"{type(exc).__name__}: {exc}".split())[:600]


def main() -> None:
    cfg = Config.from_env()
    catalog = auth.catalog(cfg)
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "v", LongType(), required=False),
    )
    tbl = catalog.create_table((NS, NAME), schema=schema)
    tbl.append(
        pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": pa.array([10, 20, 30], pa.int64())})
    )
    uri = f"{cfg.base_path}/Tables/{NS}/{NAME}"
    opts = {"bearer_token": auth.onelake_token(), "use_fabric_endpoint": "true"}
    print(f"Iceberg table {NS}.{NAME} at {uri}, 3 rows")
    try:
        start = time.time()
        version = None
        last = ""
        while time.time() - start < WAIT_SECONDS:
            try:
                dt = DeltaTable(uri, storage_options={**opts, "bearer_token": auth.onelake_token()})
                version = dt.version()
                rows = dt.to_pyarrow_table().num_rows
                waited = time.time() - start
                print(
                    f"_delta_log/ there after {waited:.0f} s: Delta version {version}, {rows} rows"
                )
                break
            except Exception as exc:  # noqa: BLE001 - not there yet
                last = one_line(exc)
                time.sleep(30)
        if version is None:
            print(f"no _delta_log/ after {WAIT_SECONDS} s; last: {last}")
            return
        batch = pa.table({"id": pa.array([4], pa.int64()), "v": pa.array([40], pa.int64())})
        for mode in ("append", "overwrite"):
            try:
                write_deltalake(
                    uri,
                    batch,
                    mode=mode,
                    storage_options={**opts, "bearer_token": auth.onelake_token()},
                )
                dt = DeltaTable(uri, storage_options={**opts, "bearer_token": auth.onelake_token()})
                n = dt.to_pyarrow_table().num_rows
                print(f"delta-rs {mode}: ACCEPTED, Delta version {dt.version()}, {n} rows")
            except Exception as exc:  # noqa: BLE001 - the refusal is the answer
                print(f"delta-rs {mode}: REFUSED: {one_line(exc)}")
        iceberg_rows = sorted(
            tuple(r.values()) for r in catalog.load_table((NS, NAME)).scan().to_arrow().to_pylist()
        )
        print(f"Iceberg table after: {iceberg_rows}")
    finally:
        catalog.purge_table((NS, NAME))
        print("purged")


if __name__ == "__main__":
    main()
