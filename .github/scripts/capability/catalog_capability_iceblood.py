"""Iceblood's Iceberg SQL, using the same fixtures and independent checks as Databend."""

from __future__ import annotations

import sys

from catalog_capability_databend import PROBES as SQL_PROBES
from catalog_capability_databend import SEED, DatabendCapability, _one_line, _say, main
from catalog_capability_duckdb import TYPES
from harness import (
    ADD_FILES_ROWS,
    NoOp,
    Refused,
    aged_cutoff,
    aged_orphan,
    geography_gate,
    geography_probes,
    namespaces_listed,
    orphan_check,
    restage_aged,
    stage_parquet,
    utc_now,
)

from bench import auth
from bench.capability.race import RaceProxy
from bench.config import ICEBERG_ENDPOINT
from bench.tpch.engines.iceblood_iceberg import connect, iceblood_version

QUESTIONS = {
    "session": "Iceblood starts and attaches the REST catalog",
    "create_table": "CREATE TABLE (unstaged)",
    "sort_order": "ALTER TABLE WRITE ORDERED BY",
    "type_promotion": "ALTER COLUMN c TYPE BIGINT",
    "partition_evolution": "ALTER TABLE SET PARTITIONED BY",
    "set_property": "ALTER TABLE SET",
    "time_travel": "VERSION AS OF snapshot ID",
    "metadata_tables": "Read snapshots and files",
    "expire_snapshots": "CALL system.expire_snapshots",
    "expire_deletes_files": "CALL system.expire_snapshots: freed files deleted",
    "rewrite_data_files": "CALL system.rewrite_data_files",
    "rewrite_manifests": "CALL system.rewrite_manifests",
    "add_files": "CALL system.add_files",
    "remove_orphan_files": "CALL system.remove_orphan_files",
    "race_append": "INSERT INTO; B appends between Iceblood's read and commit",
}
PROBES = [
    (
        group,
        QUESTIONS.get(
            key, question.replace("DATABASE", "SCHEMA").replace("PARTITION BY", "PARTITIONED BY")
        ),
        key,
    )
    for group, question, key in SQL_PROBES
]


class IcebloodCapability(DatabendCapability):
    label = "Iceblood"
    engine_clause = ""
    partition_by = "PARTITIONED BY"
    types = TYPES
    namespace_kind = "SCHEMA"
    promote = "ALTER COLUMN c TYPE BIGINT"
    evolve = "SET PARTITIONED BY (id)"
    order = "WRITE ORDERED BY id"
    properties = "SET ('probed_at' = '{run}')"

    def name(self, what: str) -> str:
        return f"ib_{self.run}_{what}"

    def sql(self, statement: str) -> list[tuple]:
        import iceblood

        _say(f"       > {_one_line(statement, 300)}")
        try:
            return self.conn.sql(statement).fetchall()
        except iceblood.Error as exc:
            raise Refused(_one_line(f"{type(exc).__name__}: {exc}")) from None

    def session(self) -> str:
        self.version = iceblood_version()
        self.proxy = RaceProxy().start()
        self.conn = connect(auth.onelake_token())
        for name, uri in (("onelake", ICEBERG_ENDPOINT), ("race", self.proxy.endpoint)):
            self.sql(
                f"ATTACH '{self.cfg.warehouse}' AS {name} (TYPE iceberg, URI '{uri}', "
                "TOKEN getenv('AZURE_STORAGE_TOKEN'), STAGE_CREATE_TABLES false)"
            )
        self.pyiceberg().create_namespace_if_not_exists(self.ns)
        self.sql(f'USE onelake."{self.ns}"')
        return namespaces_listed(self.ns, self.sql("SHOW SCHEMAS FROM onelake"), "SHOW SCHEMAS")

    def _own_rows(self, table: str, cols: str = "id, v"):
        try:
            return self.sql(f"SELECT {cols} FROM {self.t(table)} ORDER BY id")
        except Refused as exc:
            return f"Iceblood could not read it back: {exc}"

    def partition_overwrite(self) -> str:
        # Static mode, the default, replaces the whole table; DuckDB's probe sets the same option.
        self.sql("SET iceberg_partition_overwrite_mode = 'dynamic'")
        try:
            return super().partition_overwrite()
        finally:
            self.sql("SET iceberg_partition_overwrite_mode = 'static'")

    def time_travel(self) -> str:
        table = self._fresh("travel")
        snapshot = self._snapshots(table)[-1].snapshot_id
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        count = self.sql(f"SELECT count(*) FROM {self.t(table)} VERSION AS OF {snapshot}")[0][0]
        if count != 3:
            raise NoOp(f"snapshot reads {count} rows, not 3")
        return "seed snapshot reads 3 rows after appending a fourth"

    def metadata_tables(self) -> str:
        table = self._fresh("inspect")
        for suffix in ("snapshots", "files"):
            if not self.sql(f"SELECT count(*) FROM {self.t(table)}.{suffix}")[0][0]:
                raise NoOp(f"{suffix} is empty after INSERT")
        return "snapshots and files both populated"

    def read_geography(self) -> str:
        return geography_gate(
            self,
            "CREATE TABLE {t} (id BIGINT, g GEOGRAPHY) WITH ('format-version'='3')",
            "INSERT INTO {t} VALUES (1, 'POINT (-73 40)'), (2, 'POINT (151 -33)'), (3, NULL)",
            upgrade="ALTER TABLE {t} SET ('format-version' = '3')",
        )

    def _expire(self, table: str) -> None:
        self.sql(
            f"CALL system.expire_snapshots(table => '{self.ns}.{table}', "
            f"older_than => TIMESTAMP '{utc_now()}', retain_last => 1)"
        )

    def rewrite_data_files(self) -> str:
        table = self._fresh("compact")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        before = len(list(self.iceberg(table).scan().plan_files()))
        self.sql(
            f"CALL system.rewrite_data_files(table => '{self.ns}.{table}', "
            "options => map('rewrite-all', 'true'))"
        )
        after = len(list(self.iceberg(table).scan().plan_files()))
        if after >= before:
            raise NoOp(f"data files went {before} -> {after}")
        return self._expect(table, SEED + [(4, 40)], f"{before} -> {after} files")

    def rewrite_manifests(self) -> str:
        table = self._fresh("manifests")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        before = len(self._snapshots(table))
        self.sql(f"CALL system.rewrite_manifests('{self.ns}.{table}')")
        if len(self._snapshots(table)) == before:
            raise NoOp("no new snapshot committed")
        return "a new snapshot rewrote the manifests"

    def add_files(self) -> str:
        table = self._fresh("addfiles")
        folder = stage_parquet(self.iceberg(table))
        self.sql(
            f"CALL system.add_files(table => '{self.ns}.{table}', "
            f"source_table => '`parquet`.`{folder}`')"
        )
        return self._expect(table, sorted(SEED + ADD_FILES_ROWS), "add_files")

    def remove_orphan_files(self) -> str:
        table, path, age = aged_orphan(self.pyiceberg(), self.ns, "iceblood", SEED)
        cutoff = aged_cutoff(self.sql("SELECT current_timestamp")[0][0], age)
        try:
            self.sql(
                f"CALL system.remove_orphan_files(table => '{self.ns}.{table}', "
                f"older_than => TIMESTAMP '{cutoff}')"
            )
            return self._expect(table, SEED, orphan_check(self.iceberg(table), path))
        finally:
            restage_aged(self.pyiceberg(), self.ns, table)


if __name__ == "__main__":
    sys.exit(main(IcebloodCapability, geography_probes(PROBES)))
