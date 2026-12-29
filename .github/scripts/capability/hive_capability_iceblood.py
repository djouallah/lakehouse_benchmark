"""Iceblood reading raw CSVs in OneLake from a list of files, in SQL.

Its `read_csv` takes DuckDB's arguments (bench/etl/engines/iceblood_iceberg.py), so it is sent
DuckDB's statements. It has no glue extension: tables are asked with its own CREATE TABLE.
"""

from __future__ import annotations

from hive_capability_duckdb import DuckdbHive
from hive_probe import HiveProbe, run, source

from bench import auth
from bench.tpch.engines.iceblood_iceberg import connect, iceblood_version


class IcebloodHive(DuckdbHive):
    CLIENT, TITLE = "iceblood", "Iceblood"

    def start(self) -> str:
        self.conn = connect(auth.onelake_token())
        # DuckDB's default session: without a database, CREATE TABLE has nowhere to go.
        self.conn.execute("ATTACH ':memory:' AS lab")
        self.conn.execute("USE lab")
        return iceblood_version()

    def manifest_plans(self, fx):
        # CREATE TABLE, its way to name files, with the option asked for in iceblood#1809.
        t = self.unique("symlink")
        return [
            source(
                "CREATE TABLE ... WITH (input_format = 'symlink')",
                t,
                [
                    f"CREATE TABLE {t} (id BIGINT, v BIGINT, dt VARCHAR) PARTITIONED BY (dt) "
                    f"WITH (format = 'csv', location = '{fx.root}', input_format = 'symlink')"
                ],
            )
        ]

    def table_plans(self, fx, partitioned):
        # Its documented spelling only: it has no CREATE EXTERNAL TABLE.
        return HiveProbe.table_plans(self, fx, partitioned)[:1]


if __name__ == "__main__":
    run(IcebloodHive)
