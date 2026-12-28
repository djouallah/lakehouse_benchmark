"""Iceblood reading raw CSVs in OneLake from a list of files, in SQL.

Its `read_csv` takes DuckDB's arguments (bench/etl/engines/iceblood_iceberg.py), so it is sent
DuckDB's statements. It has no glue extension: the manifest is asked as Hive DDL.
"""

from __future__ import annotations

from importlib.metadata import version

from hive_capability_duckdb import DuckdbHive
from hive_probe import HiveProbe, run

from bench import auth
from bench.tpch.engines.iceblood_iceberg import connect


class IcebloodHive(DuckdbHive):
    CLIENT, TITLE = "iceblood", "Iceblood"

    def start(self) -> str:
        self.conn = connect(auth.onelake_token())
        # DuckDB's default session: without a database, CREATE TABLE has nowhere to go.
        self.conn.execute("ATTACH ':memory:' AS lab")
        self.conn.execute("USE lab")
        return version("iceblood")

    def manifest_plans(self, fx):
        return HiveProbe.manifest_plans(self, fx)

    def table_plans(self, fx, partitioned):
        return HiveProbe.table_plans(self, fx, partitioned)


if __name__ == "__main__":
    run(IcebloodHive)
