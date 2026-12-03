"""Sail: INSERT / DELETE / MERGE into an Iceberg branch, `<table>.branch_<name>` as Spark writes it.

A local Iceberg REST catalog (apache/iceberg-rest-fixture, warehouse /tmp/warehouse shared with
this host). pyiceberg creates the table and branch `audit`; Sail writes to the branch. No OneLake.
"""

from __future__ import annotations

import os

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField

URI = "http://localhost:8181"


def main() -> None:
    cat = load_catalog("rest", type="rest", uri=URI)
    cat.create_namespace("ns")
    schema = Schema(NestedField(1, "id", LongType()), NestedField(2, "v", LongType()))
    t = cat.create_table("ns.t", schema=schema)
    # The fixture writes as its own user; open the table folder to this host's writers.
    os.system("sudo chmod -R a+rwX /tmp/warehouse")
    t.append(
        pa.table({"id": pa.array([1, 2, 3], pa.int64()), "v": pa.array([10, 20, 30], pa.int64())})
    )
    t.manage_snapshots().create_branch(t.current_snapshot().snapshot_id, "audit").commit()

    os.environ["SAIL_CATALOG__LIST"] = f'[{{type="iceberg-rest", uri="{URI}", name="rest"}}]'
    import pysail
    from pysail.spark import SparkConnectServer
    from pyspark.sql import SparkSession

    server = SparkConnectServer()
    server.start()
    spark = SparkSession.builder.remote(
        f"sc://localhost:{server.listening_address[1]}"
    ).getOrCreate()
    print("pysail", pysail.__version__)
    print(
        "read main:", sorted(tuple(r) for r in spark.sql("SELECT id, v FROM rest.ns.t").collect())
    )
    for sql in (
        "SELECT id, v FROM rest.ns.t VERSION AS OF 'audit'",
        "INSERT INTO rest.ns.t.branch_audit VALUES (4, 40)",
    ):
        try:
            out = spark.sql(sql).collect()
            print(f"{sql}\n  -> OK {[tuple(r) for r in out]}")
        except Exception as exc:  # noqa: BLE001
            print(f"{sql}\n  -> FAILS {type(exc).__name__}: {' '.join(str(exc).split())[:300]}")
    t = cat.load_table("ns.t")
    on_branch = t.scan(snapshot_id=t.metadata.refs["audit"].snapshot_id).to_arrow().num_rows
    print(
        f"pyiceberg after: main {t.scan().to_arrow().num_rows} rows, branch audit {on_branch} rows"
    )


if __name__ == "__main__":
    main()
