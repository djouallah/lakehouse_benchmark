"""What the OneLake Iceberg REST catalog lets chDB (ClickHouse in-process) do.

chDB's Iceberg support is ClickHouse's own C++ implementation, so like DuckDB and Sail it is an
independent witness: a `no` it shares with the others is very likely the catalog's.

THE SESSION IS bench.capability.engines.chdb_iceberg's: a `DataLakeCatalog` database of
catalog_type 'onelake', with the engine's own bearer token signing both the catalog and storage.
Writes are ClickHouse's experimental Iceberg writer, behind allow_experimental_insert_into_iceberg.

WHERE CLICKHOUSE HAS NO STATEMENT for an operation, the probe sends the Spark form anyway, so the
`no` carries ClickHouse's own parser message and the log says whose limit it is.

IF chDB CANNOT CREATE A TABLE, the write, schema and maintenance probes still run, on a table
pyiceberg creates; their detail says so.

EVERY PROBE CHECKS ITS EFFECT through pyiceberg, which reads what the CATALOG now says rather than
what chDB cached. Accepted with no effect is a no-op, not a yes.

"""

from __future__ import annotations

import os
import sys
import time
from datetime import UTC, datetime

from harness import (
    ADD_FILES_ROWS,
    BRANCH,
    BRANCH_DELETE_ID,
    BRANCH_MERGE,
    BROKEN,
    COUNT_EXPECTED,
    EVOLVE_FIRST,
    EVOLVE_THEN,
    MAX_EXPECTED,
    MERGE_DAY,
    MERGE_DUP,
    MERGE_GAP,
    MERGE_GAP_KEEP,
    MERGE_LATE,
    MERGE_OK,
    MERGE_ONE,
    MERGE_ONE_KEEP,
    NAMESPACE,
    NESTED_TYPES,
    NOOP,
    OVERWRITE_DAY,
    PRUNE_EXPECTED,
    PRUNE_ID,
    REFUSED,
    SCALAR_TYPES,
    SKIPPED,
    SUPPORTED,
    TEMPORAL,
    TRANSFORM_ROWS,
    TS_DAY,
    TS_EXPECTED,
    TS_FROM,
    TS_TO,
    Broken,
    NoOp,
    Refused,
    Report,
    Skip,
    any_wanted,
    asked,
    branch_check,
    evolution_check,
    evolve_spec,
    expired_files_probe,
    iceberg_schema,
    make_branch,
    merge_duplicates,
    merge_source,
    merge_without_files,
    mor_fixture,
    mor_read_check,
    orphan_check,
    partition_overwrite_check,
    partition_result,
    promotion_check,
    promotion_schema,
    read_without_files,
    remove_data_files,
    remove_files_except_day,
    rows,
    same_table,
    stage_orphan,
    stage_parquet,
    stats_layout,
    tables_listed,
    transform_case,
    truncate_kind,
    type_result,
    type_schema,
    utc_now,
    verdict,
    wanted,
    write_stats_files,
)
from isolation_duckdb import MERGE_NEW_KEY, race_probe

from bench import auth, scrub
from bench.capability.engines.chdb_iceberg import DB, ChdbIceberg
from bench.capability.race import RaceProxy
from bench.config import Config

# What INSERT OVERWRITE and CREATE OR REPLACE TABLE ... AS leave in the table.
NEW_ROWS = [(7, 70), (8, 80)]
SEED = [(1, 10), (2, 20), (3, 30)]

# The VALUES literal chDB writes for each TYPE_EXPECTED case, into a table pyiceberg made.
TYPES = {
    "decimal": "12.34",
    "date": "'2026-01-02'",
    "timestamp": "'2026-01-02 03:04:05.123456'",
    "timestamptz": "'2026-01-02 03:04:05.123456'",
    "uuid": "'6f1c2d3e-4b5a-4c6d-8e7f-0123456789ab'",
    "binary": "unhex('0102')",
    "struct": "tuple(1, 'x')",
    "list": "[1, 2, 3]",
    "map": "map('k', 1)",
}


def _transform_values(kind: str) -> str:
    family = "temporal" if kind in TEMPORAL else kind
    quote = "{}" if kind == "bucket" else "'{}'"
    return ", ".join(f"({i}, {quote.format(v)})" for i, v in TRANSFORM_ROWS[family])


def _one_line(text: object, limit: int = 700) -> str:
    flat = " ".join(scrub.scrub(text).split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _say(text: object) -> None:
    print(scrub.scrub(text), flush=True)


def _values(pairs) -> str:
    return ", ".join(f"({i}, {v})" for i, v in pairs)


def _select(pairs) -> str:
    """A SELECT yielding Int64 (id, v) rows, so no insert depends on implicit casts."""
    return f"SELECT * FROM values('id Int64, v Int64', {_values(pairs)})"


def _days_select(triples) -> str:
    values = ", ".join(f"({i}, {v}, '{d}')" for i, v, d in triples)
    return f"SELECT * FROM values('id Int64, v Int64, d Date', {values})"


class ChdbCapability:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.engine = ChdbIceberg(cfg)
        self.report = Report(reason=lambda exc: _one_line(scrub.scrub_exc(exc, 2000), 600))
        self.run = "{}_{}".format(
            os.environ.get("GITHUB_RUN_ID", "local"),
            os.environ.get("GITHUB_RUN_ATTEMPT", "1"),
        )
        self.keep = os.environ.get("CAPABILITY_KEEP") == "1"
        self.ns = NAMESPACE
        self.version = "no session"
        self.can_create = False
        self.created: list[str] = []
        self.by_pyiceberg: set[str] = set()
        self._catalog = None
        self.proxy = None
        self.race_error = ""

    # -- helpers -----------------------------------------------------------------------------

    def sql(self, statement: str) -> list[tuple]:
        """One statement. chDB's own `no` becomes `Refused`, carrying its message."""
        _say(f"       > {_one_line(statement, 300)}")
        try:
            return self.engine.query(statement)
        except Exception as exc:  # noqa: BLE001 - every chDB error is an answer
            raise Refused(_one_line(f"{type(exc).__name__}: {exc}")) from None

    def name(self, what: str) -> str:
        return f"ch_{self.run}_{what}"

    def t(self, table: str) -> str:
        return f"{DB}.{self.ns}.{table}"

    def pyiceberg(self):
        if self._catalog is None:
            self._catalog = auth.catalog(self.cfg)
        return self._catalog

    def iceberg(self, table: str):
        return self.pyiceberg().load_table((self.ns, table))

    def _snapshots(self, table: str) -> list:
        return sorted(
            self.iceberg(table).metadata.snapshots,
            key=lambda s: (s.sequence_number or 0, s.timestamp_ms),
        )

    def _py_rows(self, table: str, cols=("id", "v")):
        try:
            arrow = self.iceberg(table).scan(selected_fields=cols).to_arrow()
            return sorted(tuple(row[c] for c in cols) for row in arrow.to_pylist())
        except Exception as exc:  # noqa: BLE001 - a cross-check must not decide the answer
            return f"pyiceberg could not read it: {_one_line(scrub.scrub_exc(exc, 300), 300)}"

    def _ch_rows(self, table: str, cols: str = "id, v"):
        try:
            return self.engine.query(f"SELECT {cols} FROM {self.t(table)} ORDER BY id")
        except Exception as exc:  # noqa: BLE001 - a read-back must not decide the answer
            return f"chDB could not read it back: {_one_line(exc, 300)}"

    def _expect(self, table: str, expected: list[tuple], what: str, cols=("id", "v")) -> str:
        """pyiceberg decides, because it reads the catalog; chDB's own read is reported beside."""
        py = self._py_rows(table, cols)
        ch = self._ch_rows(table, ", ".join(cols))
        made = "; table made by pyiceberg" if table in self.by_pyiceberg else ""
        if py != expected:
            raise NoOp(
                f"{what} returned success; expected {expected}, pyiceberg reads {py}, "
                f"chDB reads {ch}{made}"
            )
        agree = "chDB agrees" if ch == py else f"chDB reads {ch}"
        return f"{what}: pyiceberg reads {py}; {agree}{made}"

    def _create(self, what: str, columns: str = "id Int64, v Int64", tail: str = "") -> str:
        table = self.name(what)
        self.sql(f"CREATE TABLE {self.t(table)} ({columns}) {tail}".rstrip())
        self.created.append(table)
        return table

    def _py_create(self, what: str, partitioned: bool = False, schema=None, spec=None) -> str:
        """The same table made by pyiceberg, for when chDB cannot create one itself."""
        table = self.name(what)
        schema = schema or iceberg_schema()
        if partitioned:
            from pyiceberg.partitioning import PartitionField, PartitionSpec
            from pyiceberg.schema import Schema
            from pyiceberg.transforms import IdentityTransform
            from pyiceberg.types import NestedField, StringType

            schema = Schema(*schema.fields, NestedField(3, "p", StringType(), required=False))
            spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "p"))
        kwargs = {"partition_spec": spec} if spec else {}
        self.pyiceberg().create_table((self.ns, table), schema, **kwargs)
        self.created.append(table)
        self.by_pyiceberg.add(table)
        return table

    def _empty(self, what: str) -> str:
        """An empty (id, v) table: chDB's if it can create one, otherwise pyiceberg's."""
        return self._create(what) if self.can_create else self._py_create(what)

    def _fresh(self, what: str) -> str:
        """A table holding SEED, written by chDB."""
        table = self._empty(what)
        try:
            self.sql(f"INSERT INTO {self.t(table)} VALUES {_values(SEED)}")
        except Refused as exc:
            raise Skip(f"could not seed the table: {exc}") from None
        return table

    def _partitioned(self, what: str) -> str:
        if self.can_create:
            table = self._create(what, "id Int64, v Int64, p String", "PARTITION BY p")
        else:
            table = self._py_create(what, partitioned=True)
        try:
            self.sql(f"INSERT INTO {self.t(table)} VALUES (1, 10, 'a'), (2, 20, 'a'), (3, 30, 'b')")
        except Refused as exc:
            raise Skip(f"could not seed the table: {exc}") from None
        return table

    # -- session -----------------------------------------------------------------------------

    def session(self) -> str:
        self.engine.setup()
        # A second database, `race`, on the race proxy, for the concurrency probes only.
        self.proxy = RaceProxy().start()
        try:
            self.engine.attach("race", self.proxy.endpoint)
        except Exception as exc:  # noqa: BLE001 - only the concurrency probes depend on it
            self.race_error = _one_line(f"{type(exc).__name__}: {exc}", 300)
        self.version = self.engine.version
        listed = self.sql(
            f"SELECT count() FROM system.tables WHERE database = '{DB}' "
            f"SETTINGS show_data_lake_catalogs_in_system_tables = 1"
        )
        return f"chdb {self.version}; {listed[0][0]} catalog table(s) listed"

    # -- create ------------------------------------------------------------------------------

    def create_table(self) -> str:
        table = self._create("base")
        self.can_create = True
        tbl = self.iceberg(table)
        fields = [(f.field_id, f.name, str(f.field_type)) for f in tbl.schema().fields]
        return f"fields {fields}, format-version {tbl.metadata.format_version}"

    def create_if_not_exists(self) -> str:
        table = self._fresh("ine")
        self.sql(f"CREATE TABLE IF NOT EXISTS {self.t(table)} (id Int64, v Int64, extra Int64)")
        names = [f.name for f in self.iceberg(table).schema().fields]
        rows = self._py_rows(table)
        if "extra" in names or rows != SEED:
            raise NoOp(f"IF NOT EXISTS replaced the existing table: columns {names}, rows {rows}")
        return f"accepted, the existing table untouched: columns {names}, rows {rows}"

    def ctas(self) -> str:
        table = self.name("ctas")
        self.created.append(table)
        self.sql(f"CREATE TABLE {self.t(table)} AS {_select(SEED)}")
        return self._expect(table, SEED, "CTAS")

    def partitioned(self) -> str:
        if self.can_create:
            table = self._create("part", "id Int64, v Int64, p String", "PARTITION BY p")
        else:
            table = self._py_create("part", partitioned=True)
        self.sql(f"INSERT INTO {self.t(table)} VALUES (1, 10, 'a'), (2, 20, 'a'), (3, 30, 'b')")
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("PARTITION BY returned success and the spec is empty")
        files = list(self.iceberg(table).scan().plan_files())
        parts = {str(task.file.partition) for task in files}
        made = "; table made by pyiceberg" if table in self.by_pyiceberg else ""
        return f"spec {spec}; 3 rows over {len(parts)} partition(s), {len(files)} file(s){made}"

    def _transform(self, kind: str) -> tuple[str, str, str]:
        schema, spec, parts = transform_case(kind)
        table = self._py_create(f"tr_{kind}", schema=schema, spec=spec)
        try:
            self.sql(f"INSERT INTO {self.t(table)} VALUES {_transform_values(kind)}")
        except Refused as exc:
            return kind, REFUSED, str(exc)
        return partition_result(self.iceberg(table), kind, parts)

    def partition_bucket(self) -> str:
        return verdict([self._transform("bucket")])

    def partition_truncate(self) -> str:
        return verdict([self._transform("truncate")])

    def partition_temporal(self) -> str:
        return verdict([self._transform(kind) for kind in TEMPORAL])

    def _typed(self, name: str) -> tuple[str, str, str]:
        table = self._py_create(f"type_{name}", schema=type_schema(name))
        try:
            self.sql(f"INSERT INTO {self.t(table)} VALUES (1, {TYPES[name]})")
        except Refused as exc:
            return name, REFUSED, str(exc)
        return type_result(self.iceberg(table), name)

    def types_scalar(self) -> str:
        return verdict([self._typed(name) for name in SCALAR_TYPES])

    def types_nested(self) -> str:
        return verdict([self._typed(name) for name in NESTED_TYPES])

    def sorted_at_create(self) -> str:
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("sorted", tail="ORDER BY id")
        order = self.iceberg(table).sort_order()
        if not order.fields:
            raise NoOp("ORDER BY returned success and the table has no sort order")
        return f"sort order {order}"

    # -- write -------------------------------------------------------------------------------

    def insert_into(self) -> str:
        table = self._empty("insert")
        self.sql(f"INSERT INTO {self.t(table)} VALUES {_values(SEED)}")
        return self._expect(table, SEED, "INSERT INTO") + (
            f"; {len(self._snapshots(table))} commit(s)"
        )

    def insert_select(self) -> str:
        table = self._fresh("insertsel")
        self.sql(f"INSERT INTO {self.t(table)} SELECT id + 10, v FROM {self.t(table)}")
        return self._expect(table, SEED + [(11, 10), (12, 20), (13, 30)], "INSERT INTO ... SELECT")

    def delete_from(self) -> str:
        table = self._fresh("delete")
        self.sql(f"DELETE FROM {self.t(table)} WHERE id = 1")
        return self._expect(table, SEED[1:], "DELETE FROM")

    def alter_delete(self) -> str:
        table = self._fresh("altdelete")
        self.sql(f"ALTER TABLE {self.t(table)} DELETE WHERE id = 1")
        return self._expect(table, SEED[1:], "ALTER TABLE ... DELETE")

    def update(self) -> str:
        table = self._fresh("update")
        self.sql(f"UPDATE {self.t(table)} SET v = 999 WHERE id = 1")
        return self._expect(table, [(1, 999), (2, 20), (3, 30)], "UPDATE")

    def alter_update(self) -> str:
        table = self._fresh("altupdate")
        self.sql(f"ALTER TABLE {self.t(table)} UPDATE v = 999 WHERE id = 1")
        return self._expect(table, [(1, 999), (2, 20), (3, 30)], "ALTER TABLE ... UPDATE")

    def merge_into(self) -> str:
        table = self._fresh("merge")
        self.sql(
            f"MERGE INTO {self.t(table)} t USING ({_select([(1, 777), (9, 90)])}) s "
            f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
            f"WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
        )
        return self._expect(table, [(1, 777), (2, 20), (3, 30), (9, 90)], "MERGE INTO")

    def truncate(self) -> str:
        table = self._fresh("truncate")
        self.sql(f"TRUNCATE TABLE {self.t(table)}")
        result = self._expect(table, [], "TRUNCATE")
        return f"{result}; {truncate_kind(self.iceberg(table))}"

    def insert_overwrite(self) -> str:
        table = self._fresh("overwrite")
        uuid = self.iceberg(table).metadata.table_uuid
        self.sql(f"INSERT OVERWRITE TABLE {self.t(table)} {_select([(7, 70), (8, 80)])}")
        return same_table(
            self.iceberg(table), uuid, self._expect(table, [(7, 70), (8, 80)], "INSERT OVERWRITE")
        )

    def create_or_replace(self) -> str:
        """CREATE OR REPLACE TABLE ... AS over an existing table: the same table (its uuid kept),
        holding only the new rows. A drop and a fresh create is not a replace."""
        table = self._fresh("replace")
        uuid = self.iceberg(table).metadata.table_uuid
        self.sql(f"CREATE OR REPLACE TABLE {self.t(table)} AS {_select(NEW_ROWS)}")
        result = self._expect(table, NEW_ROWS, "CREATE OR REPLACE TABLE ... AS")
        if self.iceberg(table).metadata.table_uuid != uuid:
            raise Refused(f"{result}, but as a NEW table: dropped and re-created, not replaced")
        return f"{result}; same table"

    # -- schema ------------------------------------------------------------------------------

    def add_column(self) -> str:
        table = self._fresh("addcol")
        self.sql(f"ALTER TABLE {self.t(table)} ADD COLUMN w Nullable(Int64)")
        names = [f.name for f in self.iceberg(table).schema().fields]
        if "w" not in names:
            raise NoOp(f"returned success and the schema is {names}")
        return f"schema {names}"

    def drop_column(self) -> str:
        table = self._fresh("dropcol")
        self.sql(f"ALTER TABLE {self.t(table)} DROP COLUMN v")
        names = [f.name for f in self.iceberg(table).schema().fields]
        if "v" in names:
            raise NoOp(f"returned success and the schema is still {names}")
        return f"schema now {names}"

    def rename_column(self) -> str:
        table = self._fresh("renamecol")
        self.sql(f"ALTER TABLE {self.t(table)} RENAME COLUMN v TO v2")
        names = [f.name for f in self.iceberg(table).schema().fields]
        if "v2" not in names:
            raise NoOp(f"returned success and the schema is still {names}")
        return self._expect(table, SEED, "renamed, data kept", ("id", "v2"))

    def type_promotion(self) -> str:
        table = self._py_create("promote", schema=promotion_schema())
        self.sql(f"INSERT INTO {self.t(table)} VALUES (1, 7)")
        self.sql(f"ALTER TABLE {self.t(table)} MODIFY COLUMN c Nullable(Int64)")
        return promotion_check(self.iceberg(table)) + "; table made by pyiceberg"

    def partition_evolution(self) -> str:
        table = self._fresh("specevo")
        self.sql(f"ALTER TABLE {self.t(table)} ADD PARTITION FIELD bucket(4, id)")
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("returned success and the table is still unpartitioned")
        return f"spec now {spec}"

    def write_after_evolution(self) -> str:
        """chDB cannot evolve the spec in SQL, so pyiceberg adds bucket(4, id), as for Polars;
        chDB writes before and after."""
        table = self._empty("evowrite")
        first = ", ".join(f"({i}, {v})" for i, v in EVOLVE_FIRST)
        then = ", ".join(f"({i}, {v})" for i, v in EVOLVE_THEN)
        self.sql(f"INSERT INTO {self.t(table)} VALUES {first}")
        evolve_spec(self.iceberg(table))
        self.sql(f"INSERT INTO {self.t(table)} VALUES {then}")
        count = self.sql(f"SELECT count(*) FROM {self.t(table)}")[0][0]
        return evolution_check(self.iceberg(table), count)

    def set_property(self) -> str:
        table = self._fresh("props")
        self.sql(f"ALTER TABLE {self.t(table)} SET TBLPROPERTIES ('probed-at' = '{self.run}')")
        if self.iceberg(table).properties.get("probed-at") != self.run:
            raise NoOp("returned success and the property is not on the table")
        return "the property is on the table"

    def sort_order_evolution(self) -> str:
        table = self._fresh("sortevo")
        self.sql(f"ALTER TABLE {self.t(table)} MODIFY ORDER BY id")
        order = self.iceberg(table).sort_order()
        if not order.fields:
            raise NoOp("MODIFY ORDER BY returned success and the table has no sort order")
        return f"sort order now {order}"

    # -- read --------------------------------------------------------------------------------

    def time_travel(self) -> str:
        table = self._fresh("travel")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        first = self._snapshots(table)[0].snapshot_id
        rows_then = self.sql(
            f"SELECT count() FROM {self.t(table)} SETTINGS iceberg_snapshot_id = {first}"
        )
        if rows_then[0][0] != 3:
            raise NoOp(f"iceberg_snapshot_id of the first snapshot reads {rows_then[0][0]} rows")
        return "SETTINGS iceberg_snapshot_id of the first snapshot reads 3 rows (the table has 4)"

    def metadata_tables(self) -> str:
        table = self._fresh("inspect")
        # chdb-core 26.9 loads every table in the catalog for this query, not only the one in the
        # WHERE (pushdown is ClickHouse#113867, 26.10), and one unreadable table elsewhere in the
        # lakehouse fails it. The setting skips those; the question is about this table.
        found = self.sql(
            f"SELECT count() FROM system.iceberg_history "
            f"WHERE database = '{DB}' AND table = '{self.ns}.{table}' "
            f"SETTINGS database_datalake_require_metadata_access = 0"
        )
        if found[0][0] == 0:
            raise NoOp("system.iceberg_history has no row for the table")
        return f"system.iceberg_history reads {found[0][0]} snapshot(s)"

    def _stats_table(self, what: str, partitioned: bool = False) -> str:
        """harness.STATS_FILES, written by pyiceberg: four files with known min/max bounds."""
        layout = stats_layout(partitioned)
        table = self._py_create(what, schema=layout["schema"], spec=layout.get("partition_spec"))
        write_stats_files(self.iceberg(table), partitioned)
        return table

    def select_table(self) -> str:
        """pyiceberg creates and seeds the table; the engine reads it by its catalog name."""
        table = self.name("select")
        self.pyiceberg().create_table((self.ns, table), schema=iceberg_schema())
        self.created.append(table)
        self.pyiceberg().load_table((self.ns, table)).append(rows(SEED))
        found = sorted(
            tuple(int(x) for x in r) for r in self.sql(f"SELECT id, v FROM {self.t(table)}")
        )
        if found != SEED:
            raise NoOp(f"reads {found}, pyiceberg wrote {SEED}")
        return f"SELECT id, v FROM the catalog table reads the {len(SEED)} rows pyiceberg wrote"

    def file_pruning(self) -> str:
        table = self._stats_table("prune")
        gone = remove_data_files(self.iceberg(table), keep_id=PRUNE_ID)
        return read_without_files(
            f"SELECT v WHERE id = {PRUNE_ID}",
            lambda: self.sql(f"SELECT v FROM {self.t(table)} WHERE id = {PRUNE_ID}"),
            PRUNE_EXPECTED,
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)}"),
            gone,
        )

    def _merge_pruned(
        self, what: str, keep, pairs, partitioned: bool = False, scoped: bool = False
    ) -> str:
        """harness.merge_without_files: an upsert of `pairs` into the four-file stats table.
        `scoped` adds the batch's days to ON as literals, as a production MERGE does."""
        days = sorted({p[2] for p in pairs}) if scoped else []
        literals = ", ".join(f"CAST('{d}' AS DATE)" for d in days)
        scope = f" AND t.d IN ({literals})" if days else ""
        table = self._stats_table(what, partitioned)

        def statement(table: str) -> str:
            if partitioned:
                return (
                    f"MERGE INTO {self.t(table)} t USING ({merge_source(pairs)}) s "
                    f"ON t.id = s.id AND t.d = s.d{scope} WHEN MATCHED THEN UPDATE SET v = s.v "
                    "WHEN NOT MATCHED THEN INSERT (id, v, d) VALUES (s.id, s.v, s.d)"
                )
            return (
                f"MERGE INTO {self.t(table)} t USING ({_select(pairs)}) s "
                f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
            )

        return merge_without_files(
            self.iceberg(table),
            keep,
            pairs,
            lambda: self.sql(statement(table)),
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)}"),
            lambda: self.sql(statement(self._stats_table(f"{what}ok", partitioned))),
        )

    def merge_pruning(self) -> str:
        return self._merge_pruned("mprune", MERGE_ONE_KEEP, MERGE_ONE)

    def merge_pruning_gap(self) -> str:
        return self._merge_pruned("mprunegap", MERGE_GAP_KEEP, MERGE_GAP)

    def merge_partition(self) -> str:
        return self._merge_pruned("mpart", MERGE_ONE_KEEP, MERGE_DAY, partitioned=True)

    def merge_partition_late(self) -> str:
        return self._merge_pruned("mpartlate", MERGE_GAP_KEEP, MERGE_LATE, partitioned=True)

    def merge_partition_scoped(self) -> str:
        return self._merge_pruned(
            "mpartscope", MERGE_GAP_KEEP, MERGE_LATE, partitioned=True, scoped=True
        )

    def merge_duplicate_keys(self) -> str:
        def statement(table: str, pairs) -> str:
            return (
                f"MERGE INTO {self.t(table)} t USING ({_select(pairs)}) s "
                "ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
            )

        table = self._stats_table("mdup")
        return merge_duplicates(
            self.iceberg(table),
            lambda: self.sql(statement(table, MERGE_DUP)),
            lambda: self.sql(statement(self._stats_table("mdupok"), MERGE_OK)),
        )

    def partition_overwrite(self) -> str:
        """INSERT OVERWRITE of one day into the date-partitioned stats table: only that day is
        replaced."""
        table = self._stats_table("povw", True)
        source = _days_select(OVERWRITE_DAY)
        self.sql(f"INSERT OVERWRITE TABLE {self.t(table)} {source}")
        return partition_overwrite_check(self.iceberg(table), "INSERT OVERWRITE TABLE")

    def count_from_metadata(self) -> str:
        table = self._stats_table("count")
        gone = remove_data_files(self.iceberg(table))
        return read_without_files(
            "SELECT count(*)",
            lambda: self.sql(f"SELECT count(*) FROM {self.t(table)}"),
            COUNT_EXPECTED,
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)}"),
            gone,
        )

    def transform_pruning(self) -> str:
        """day(ts) partitions and no column statistics: only the partition value can prune."""
        table = self._stats_table("tsprune", "ts")
        gone = remove_files_except_day(self.iceberg(table))
        lo, hi = (f"toDateTime64('{TS_FROM}', 6)", f"toDateTime64('{TS_TO}', 6)")
        return read_without_files(
            f"SELECT sum(v) WHERE ts in day {TS_DAY}",
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)} WHERE ts >= {lo} AND ts < {hi}"),
            TS_EXPECTED,
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)}"),
            gone,
        )

    def read_mor_deletes(self) -> str:
        table = mor_fixture(self.pyiceberg(), self.ns)
        return mor_read_check(self.sql(f"SELECT id, v FROM {self.t(table)}"), "SELECT id, v")

    def max_from_metadata(self) -> str:
        table = self._stats_table("max")
        gone = remove_data_files(self.iceberg(table))
        return read_without_files(
            "SELECT max(id)",
            lambda: self.sql(f"SELECT max(id) FROM {self.t(table)}"),
            MAX_EXPECTED,
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)}"),
            gone,
        )

    # -- refs --------------------------------------------------------------------------------

    def _branch(self, table: str) -> str:
        """The branch as a write target. Asked in Spark's form; ClickHouse documents no branch
        write."""
        return f"{DB}.`{self.ns}.{table}.branch_{BRANCH}`"

    def _branch_table(self, what: str) -> str:
        table = self._stats_table(what)
        make_branch(self.iceberg(table))
        return table

    def branch_insert(self) -> str:
        table = self._branch_table("brins")
        self.sql(f"INSERT INTO {self._branch(table)} VALUES (4, 40)")
        return branch_check(self.iceberg(table), "insert", "INSERT INTO the branch")

    def branch_delete(self) -> str:
        table = self._branch_table("brdel")
        self.sql(f"DELETE FROM {self._branch(table)} WHERE id = {BRANCH_DELETE_ID}")
        return branch_check(self.iceberg(table), "delete", "DELETE on the branch")

    def branch_merge(self) -> str:
        table = self._branch_table("brmrg")
        self.sql(
            f"MERGE INTO {self._branch(table)} t USING ({_select(BRANCH_MERGE)}) s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
        )
        return branch_check(self.iceberg(table), "merge", "MERGE into the branch")

    def create_branch(self) -> str:
        table = self._fresh("branch")
        self.sql(f"ALTER TABLE {self.t(table)} CREATE BRANCH probe_branch")
        refs = sorted(self.iceberg(table).metadata.refs)
        if "probe_branch" not in refs:
            raise NoOp(f"returned success and the refs are {refs}")
        return f"refs now {refs}"

    def create_tag(self) -> str:
        table = self._fresh("tag")
        self.sql(f"ALTER TABLE {self.t(table)} CREATE TAG probe_tag")
        refs = sorted(self.iceberg(table).metadata.refs)
        if "probe_tag" not in refs:
            raise NoOp(f"returned success and the refs are {refs}")
        return f"refs now {refs}"

    # -- maintenance -------------------------------------------------------------------------

    def _expire(self, table: str) -> None:
        """The engine's expiry, asked by expire_snapshots and expire_deletes_files."""
        # The cutoff must be past the last commit, which can land in the same second as `now`;
        # and ClickHouse also keeps every snapshot younger than
        # `iceberg_expire_default_max_snapshot_age_ms` (5 days by default) when the table has no
        # `history.expire.max-snapshot-age-ms`, so a cutoff alone expires nothing young.
        time.sleep(2)
        now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
        self.sql(
            f"ALTER TABLE {self.t(table)} EXECUTE expire_snapshots('{now}') "
            f"SETTINGS allow_experimental_expire_snapshots = 1, "
            f"iceberg_expire_default_max_snapshot_age_ms = 0"
        )

    def expire_snapshots(self) -> str:
        table = self._fresh("expire")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (5, 50)")
        before = len(self._snapshots(table))
        self._expire(table)
        after = len(self._snapshots(table))
        if after >= before:
            raise NoOp(f"returned success and history went {before} -> {after}")
        return f"history {before} -> {after} snapshot(s)"

    def expire_deletes_files(self) -> str:
        """The files only expired snapshots reached are gone from storage (harness)."""
        return expired_files_probe(self, self.pyiceberg(), self._expire)

    def compaction(self) -> str:
        table = self._fresh("compact")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        before = len(list(self.iceberg(table).scan().plan_files()))
        self.sql(
            f"OPTIMIZE TABLE {self.t(table)} SETTINGS allow_experimental_iceberg_compaction = 1"
        )
        after = len(list(self.iceberg(table).scan().plan_files()))
        if after >= before:
            raise NoOp(f"returned success and data files went {before} -> {after}")
        return self._expect(table, SEED + [(4, 40)], f"{before} -> {after} data file(s), data kept")

    # -- catalog -----------------------------------------------------------------------------

    def add_files(self) -> str:
        """Register a Parquet file no snapshot references (harness.stage_parquet)."""
        table = self._fresh("addfiles")
        folder = stage_parquet(self.iceberg(table))
        self.sql(
            f"CALL system.add_files(table => '{self.ns}.{table}', "
            f"source_table => 'parquet.`{folder}`')"
        )
        return self._expect(table, sorted(SEED + ADD_FILES_ROWS), "add_files")

    def remove_orphan_files(self) -> str:
        """Delete a file no snapshot references (harness.stage_orphan); the rows stay."""
        table = self._fresh("orphans")
        path = stage_orphan(self.iceberg(table))
        self.sql(
            f"CALL system.remove_orphan_files(table => '{self.ns}.{table}', "
            f"older_than => TIMESTAMP '{utc_now()}')"
        )
        return self._expect(table, SEED, orphan_check(self.iceberg(table), path))

    def rewrite_manifests(self) -> str:
        """OPTIMIZE TABLE ... MANIFEST, manifest-only compaction; the threshold is set to 0 so the
        probe's few manifests qualify (`iceberg_manifest_min_count_to_compact`, 100 by default)."""
        table = self._fresh("manifests")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (4, 40)")
        before = len(self._snapshots(table))
        self.sql(
            f"OPTIMIZE TABLE {self.t(table)} MANIFEST "
            f"SETTINGS allow_experimental_iceberg_compaction = 1, "
            f"iceberg_manifest_min_count_to_compact = 0"
        )
        if len(self._snapshots(table)) == before:
            raise NoOp("returned success and no new snapshot was committed")
        return self._expect(table, SEED + [(4, 40)], "manifests rewritten in a new snapshot")

    def namespace_create(self) -> str:
        """ClickHouse has no statement for a catalog namespace. Its only way to make one is a
        CREATE TABLE inside it (RestCatalog creates the namespace first)."""
        ns = self.name("ns")
        table = f"{DB}.`{ns}.t`"
        try:
            self.sql(f"CREATE TABLE {table} (id Int64, v Int64)")
        finally:
            listed = (ns,) in self.pyiceberg().list_namespaces()
            if listed:
                for ident in self.pyiceberg().list_tables(ns):
                    self.pyiceberg().purge_table(ident)
                self.pyiceberg().drop_namespace(ns)
        if not listed:
            raise NoOp("CREATE TABLE in a new namespace returned success and pyiceberg lists none")
        return f"`{ns}` created through CREATE TABLE in it; pyiceberg lists it"

    def namespace_drop(self) -> str:
        raise Refused("ClickHouse has no statement to drop a catalog namespace")

    def namespace_existing(self) -> str:
        raise Refused("ClickHouse has no statement for a catalog namespace")

    def list_tables(self) -> str:
        """The attached database names each catalog table `ns.table`: the probe namespace's are
        the names under its prefix."""
        statement = f"SHOW TABLES FROM {DB}"
        prefix = f"{self.ns}."

        def fetch() -> list[tuple]:
            names = [str(r[0]) for r in self.sql(statement)]
            return [(n[len(prefix) :],) for n in names if n.startswith(prefix)]

        return tables_listed(self.pyiceberg(), self.ns, statement, fetch)

    def list_namespaces(self) -> str:
        raise Refused("ClickHouse has no statement that lists a catalog's namespaces")

    def drop_table(self) -> str:
        table = self._fresh("drop")
        made = "; table made by pyiceberg" if table in self.by_pyiceberg else ""
        tbl = self.iceberg(table)
        data = [task.file.file_path for task in tbl.scan().plan_files()]
        self.sql(f"DROP TABLE {self.t(table)}")
        if self.pyiceberg().table_exists((self.ns, table)):
            raise NoOp(f"returned success and the catalog still has it{made}")
        self.created.remove(table)
        try:
            left = sum(1 for path in data if tbl.io.new_input(path).exists())
            files = f"{left} of {len(data)} data file(s) still in storage"
        except Exception as exc:  # noqa: BLE001 - informational
            files = f"could not check storage: {_one_line(scrub.scrub_exc(exc, 200), 200)}"
        return f"gone from the catalog; {files}{made}"

    # -- concurrency -------------------------------------------------------------------------

    def _race(self, key: str, statement: str) -> str:
        """pyiceberg makes and seeds the table; chDB writes through the `race` database, whose
        commit bench.capability.race holds until pyiceberg's has landed."""
        if self.proxy is None:
            raise Skip("no chDB session")
        if self.race_error:
            raise Broken(f"the `race` database on the proxy did not attach: {self.race_error}")
        table = self.name(key)
        self.pyiceberg().create_table((self.ns, table), schema=iceberg_schema())
        self.created.append(table)
        self.iceberg(table).append(rows(SEED))
        raced = f"race.`{self.ns}.{table}`"
        return race_probe(
            key, self.pyiceberg(), self.proxy, table, lambda: self.sql(statement.format(t=raced))
        )

    def race_append(self) -> str:
        return self._race("race_append", "INSERT INTO {t} VALUES (5, 50)")

    def race_delete(self) -> str:
        return self._race("race_delete", "DELETE FROM {t} WHERE id = 1")

    def race_update(self) -> str:
        return self._race("race_update", "ALTER TABLE {t} UPDATE v = v + 1 WHERE id = 2")

    def race_merge(self) -> str:
        try:
            return self._race("race_merge", MERGE_NEW_KEY)
        except Broken as exc:
            # chDB has no MERGE statement on Iceberg: its no, not a race that could not be run.
            if "commits [none]" in str(exc) and "SYNTAX_ERROR" in str(exc):
                raise Refused(str(exc)) from None
            raise

    # -- teardown ----------------------------------------------------------------------------

    def drop_everything(self) -> None:
        if not self.created:
            return
        if self.keep:
            print(f"\nCAPABILITY_KEEP=1; left {len(self.created)} table(s) behind")
            return
        dropped, left = 0, []
        for table in self.created:
            try:
                if self.pyiceberg().table_exists((self.ns, table)):
                    self.pyiceberg().purge_table((self.ns, table))
                dropped += 1
            except Exception as exc:  # noqa: BLE001 - teardown is best effort, by design
                left.append(f"{table} ({_one_line(exc, 80)})")
        print(f"\ndropped {dropped} probe table(s)" + (f"; left behind {left}" if left else ""))


PROBES = [
    ("session", "chDB attaches the catalog (DataLakeCatalog, catalog_type 'onelake')", "session"),
    ("create", "CREATE TABLE", "create_table"),
    ("create", "CREATE TABLE IF NOT EXISTS on an existing table", "create_if_not_exists"),
    ("create", "CREATE TABLE ... AS SELECT", "ctas"),
    ("create", "PARTITION BY p, then INSERT", "partitioned"),
    ("create", "ORDER BY at create (sort order)", "sorted_at_create"),
    ("create", "INSERT into bucket(4, id) partitions", "partition_bucket"),
    ("create", "INSERT into truncate(2, x) partitions", "partition_truncate"),
    ("create", "INSERT into year / month / day / hour partitions", "partition_temporal"),
    ("create", "types: decimal, date, timestamp, timestamptz, uuid, binary", "types_scalar"),
    ("create", "nested types: struct, list, map", "types_nested"),
    ("write", "INSERT INTO ... VALUES", "insert_into"),
    ("write", "INSERT INTO ... SELECT", "insert_select"),
    ("write", "DELETE FROM", "delete_from"),
    ("write", "ALTER TABLE ... DELETE WHERE", "alter_delete"),
    ("write", "UPDATE ... SET", "update"),
    ("write", "ALTER TABLE ... UPDATE", "alter_update"),
    ("write", "MERGE INTO", "merge_into"),
    ("write", "TRUNCATE TABLE", "truncate"),
    ("write", "INSERT OVERWRITE TABLE", "insert_overwrite"),
    ("write", "CREATE OR REPLACE TABLE ... AS", "create_or_replace"),
    ("schema", "ALTER TABLE ADD COLUMN", "add_column"),
    ("schema", "ALTER TABLE DROP COLUMN", "drop_column"),
    ("schema", "ALTER TABLE RENAME COLUMN", "rename_column"),
    ("schema", "MODIFY COLUMN c Int64 (int -> long)", "type_promotion"),
    ("schema", "ALTER TABLE ADD PARTITION FIELD (partition evolution)", "partition_evolution"),
    ("schema", "INSERT, pyiceberg adds bucket(4, id), INSERT", "write_after_evolution"),
    ("schema", "ALTER TABLE SET TBLPROPERTIES", "set_property"),
    ("schema", "ALTER TABLE MODIFY ORDER BY (sort order evolution)", "sort_order_evolution"),
    ("read", "time travel, SETTINGS iceberg_snapshot_id", "time_travel"),
    ("read", "metadata (system.iceberg_history)", "metadata_tables"),
    ("read", "SELECT a table by its catalog name", "select_table"),
    ("read", "WHERE id = 22 with the other data files deleted (file pruning)", "file_pruning"),
    ("read", "max(id) with every data file deleted (min/max from metadata)", "max_from_metadata"),
    ("read", "count(*) with every data file deleted (count from metadata)", "count_from_metadata"),
    ("read", "WHERE on ts of a day(ts) table, no column statistics", "transform_pruning"),
    ("read", "SELECT a table with Spark's position delete files", "read_mor_deletes"),
    ("read", "MERGE, keys in one data file, others deleted", "merge_pruning"),
    ("read", "MERGE, keys in the first and last files", "merge_pruning_gap"),
    ("read", "MERGE into a date-partitioned table, one day", "merge_partition"),
    ("read", "MERGE into a date-partitioned table, today and an old day", "merge_partition_late"),
    ("read", "MERGE, partitioned table, days as literals in ON", "merge_partition_scoped"),
    ("write", "MERGE with two batch rows for one key", "merge_duplicate_keys"),
    ("write", "INSERT OVERWRITE of one day, partitioned table", "partition_overwrite"),
    ("refs", "ALTER TABLE ... CREATE BRANCH", "create_branch"),
    ("refs", "ALTER TABLE ... CREATE TAG", "create_tag"),
    ("refs", "INSERT INTO a branch", "branch_insert"),
    ("refs", "DELETE on a branch", "branch_delete"),
    ("refs", "MERGE into a branch", "branch_merge"),
    ("maintenance", "ALTER TABLE ... EXECUTE expire_snapshots", "expire_snapshots"),
    ("maintenance", "EXECUTE expire_snapshots: freed files deleted", "expire_deletes_files"),
    ("maintenance", "OPTIMIZE TABLE (compaction)", "compaction"),
    ("maintenance", "rewrite manifests (no statement)", "rewrite_manifests"),
    ("maintenance", "add files (Spark's CALL; no statement)", "add_files"),
    ("maintenance", "remove orphan files (Spark's CALL; no statement)", "remove_orphan_files"),
    ("catalog", "CREATE TABLE in a new namespace (no namespace statement)", "namespace_create"),
    ("catalog", "drop a namespace (no namespace statement)", "namespace_drop"),
    ("catalog", "namespace IF NOT EXISTS (no namespace statement)", "namespace_existing"),
    ("catalog", "list tables of a namespace in SQL", "list_tables"),
    ("catalog", "list the catalog's namespaces in SQL", "list_namespaces"),
    ("catalog", "DROP TABLE", "drop_table"),
    ("concurrency", "INSERT INTO; B appends between chDB's read and commit", "race_append"),
    ("concurrency", "DELETE id 1; B appends", "race_delete"),
    ("concurrency", "ALTER TABLE ... UPDATE v = v + 1 on id 2; B appends", "race_update"),
    ("concurrency", "MERGE of new id 4; B inserts id 4 first", "race_merge"),
]


def write_step_summary(probe: ChdbCapability) -> None:
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if not target:
        return
    counts = probe.report.tally()
    lines = [
        "## OneLake Iceberg REST catalog, asked by chDB",
        "",
        f"{counts[SUPPORTED]} supported · {counts[REFUSED]} refused · "
        f"{counts[NOOP]} accepted then ignored · "
        f"{counts[SKIPPED]} skipped · {counts[BROKEN]} could not be asked",
        "",
        *probe.report.markdown(),
        "",
        f"chdb `{probe.version}` · namespace `{probe.ns}` · run `{probe.run}`",
    ]
    with open(target, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main() -> int:
    if not any_wanted(PROBES):
        print(f"this run asks none of {', '.join(sorted(asked()))} of this client")
        return 0
    cfg = Config.from_env()
    probe = ChdbCapability(cfg)
    print(f"workspace {cfg.workspace_id}  lakehouse {cfg.lakehouse_id}  namespace {NAMESPACE}")

    try:
        for group, question, method in PROBES:
            if not wanted(method):
                continue
            ok = probe.report.run(group, question, getattr(probe, method))
            if not ok and method == "session":
                print("\nstopped: no chDB session, so nothing below could be asked")
                write_step_summary(probe)
                return 1
    finally:
        try:
            probe.drop_everything()
        except Exception as exc:  # noqa: BLE001 - teardown must not mask the findings
            print(f"  warning: teardown failed: {_one_line(exc, 200)}")
        probe.engine.close()
        if probe.proxy is not None:
            probe.proxy.close()

    counts = probe.report.tally()
    print("\n" + "\n".join(probe.report.markdown()))
    print(
        f"\n{counts[SUPPORTED]} supported, {counts[REFUSED]} refused, "
        f"{counts[NOOP]} accepted then ignored, "
        f"{counts[SKIPPED]} skipped, {counts[BROKEN]} could not be asked"
    )
    write_step_summary(probe)
    probe.report.save("chdb", probe.version)
    return 0


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    # The embedded ClickHouse server may leave threads behind; a plain exit could then hang until
    # the job timeout. The findings are already printed and summarised.
    os._exit(code)
