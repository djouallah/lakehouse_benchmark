"""Stock Spark reading every workload leg's tables, for the daily dbt tests.

Spark is the reference reader: one session, the same SQL (the spark tree's tests), whatever engine
wrote the table. Since 2026-11-28 it replaces DuckDB as table maintenance's tester: DuckDB 2.0.1
refuses every Sail table (OneLake writes `last-partition-id: -1` for Sail's createTable, which sends
no partition-spec: lakehq/sail#3124).

SPARK 4.1, THE BENCHMARK'S OWN PIN. Iceberg 1.12.0 published no Spark 4.2 runtime to Maven
(iceberg-spark-runtime-4.2_2.13:1.12.0 is a 404). So this is bench's stock Spark session
(bench/tpch/engines/pyspark_iceberg.py: the OIDC storage credential, the `onelake` REST catalog as
the default and current one). dbt-spark renders a ref as `schema.table`, which that catalog
resolves.
"""

from __future__ import annotations

from bench.tpch.engines.pyspark_iceberg import PysparkIceberg


class SparkReader(PysparkIceberg):
    name = "spark"

    def _extra_config(self) -> dict[str, str]:
        return {
            "spark.sql.session.timeZone": "UTC",
            # dbt-spark's macros are written for stock Spark, where "x" is a string; bench's
            # session reads it as an identifier, for TPC-DS (workload_run_engine.start_gluten).
            "spark.sql.ansi.doubleQuotedIdentifiers": "false",
        }
