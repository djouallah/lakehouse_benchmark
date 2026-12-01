"""Does OSS Spark + Iceberg prune partitions in a MERGE that matches on the partition column?

Local Hadoop catalog, no OneLake. A table partitioned by DATE d, one data file per day; the
files of the days the batch does not touch are deleted from disk, so a MERGE that opens them
fails. Variants:
  A  ON t.id = s.id AND t.d = s.d                      (the capability probe's MERGE)
  B  A + AND t.d IN (<the batch's days>) as literals   (static predicate)
  C  A with dynamicPartitionPruning.reuseBroadcastOnly=false
  D  A on a merge-on-read table
"""

from __future__ import annotations

import os
import shutil
from urllib.parse import urlparse

from pyspark.sql import SparkSession

WH = "/tmp/wh"
DAYS = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]
BATCH = (
    "SELECT * FROM VALUES (CAST(22 AS BIGINT), CAST(999 AS BIGINT), DATE'2026-01-03'), "
    "(CAST(24 AS BIGINT), CAST(240 AS BIGINT), DATE'2026-01-03') AS s(id, v, d)"
)
MERGE = (
    "MERGE INTO local.db.{t} t USING ({batch}) s ON t.id = s.id AND t.d = s.d{extra} "
    "WHEN MATCHED THEN UPDATE SET t.v = s.v "
    "WHEN NOT MATCHED THEN INSERT (id, v, d) VALUES (s.id, s.v, s.d)"
)

shutil.rmtree(WH, ignore_errors=True)
spark = (
    SparkSession.builder.master("local[4]")
    .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0")
    .config(
        "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    )
    .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.local.type", "hadoop")
    .config("spark.sql.catalog.local.warehouse", WH)
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version)


def table(name: str, mor: bool) -> None:
    props = (
        " TBLPROPERTIES ('write.merge.mode'='merge-on-read', 'write.update.mode'='merge-on-read',"
        " 'write.delete.mode'='merge-on-read')"
        if mor
        else ""
    )
    spark.sql(
        f"CREATE TABLE local.db.{name} (id BIGINT, v BIGINT, d DATE) USING iceberg "
        f"PARTITIONED BY (d){props}"
    )
    for n, day in enumerate(DAYS):
        values = ", ".join(f"({n * 10 + i}, {(n * 10 + i) * 10}, DATE'{day}')" for i in (1, 2, 3))
        spark.sql(f"INSERT INTO local.db.{name} VALUES {values}")
    files = spark.sql(f"SELECT file_path, partition.d AS d FROM local.db.{name}.files").collect()
    assert len(files) == 4, files
    for f in files:
        if str(f.d) != "2026-01-03":
            os.remove(urlparse(f.file_path).path)


def root(exc: Exception) -> str:
    text = str(exc)
    for marker in ("FileNotFoundException", "does not exist", "No such file"):
        i = text.find(marker)
        if i >= 0:
            return text[max(0, i - 40) : i + 220].replace("\n", " ")
    return text.splitlines()[0][:300]


def run(label: str, name: str, mor: bool = False, extra: str = "", conf: dict | None = None):
    table(name, mor)
    for k, v in (conf or {}).items():
        spark.conf.set(k, v)
    sql = MERGE.format(t=name, batch=BATCH, extra=extra)
    try:
        spark.sql(sql)
        got = spark.sql(f"SELECT id, v FROM local.db.{name} WHERE d = DATE'2026-01-03' ORDER BY id")
        print(f"{label}: OK, day 3 now {[tuple(r) for r in got.collect()]}")
    except Exception as exc:  # noqa: BLE001
        print(f"{label}: FAILS, opens a deleted file: {root(exc)}")
    for k in conf or {}:
        spark.conf.unset(k)


table("explained", False)
print("EXPLAIN (A):")
print(
    spark.sql("EXPLAIN FORMATTED " + MERGE.format(t="explained", batch=BATCH, extra="")).collect()[
        0
    ][0]
)

run("A  ON id AND d", "a")
run("B  + t.d IN (DATE'2026-01-03')", "b", extra=" AND t.d IN (DATE'2026-01-03')")
run(
    "C  reuseBroadcastOnly=false",
    "c",
    conf={"spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly": "false"},
)
run("D  merge-on-read", "d", mor=True)
