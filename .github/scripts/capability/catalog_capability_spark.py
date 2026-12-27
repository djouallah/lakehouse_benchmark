"""What Apache Spark can do against the OneLake Iceberg REST catalog.

SPARK IS THE REFERENCE. It runs the Iceberg Java library, which implements the spec most
completely, so its column is what every other engine's is read against. Sail speaks the same
Spark SQL with its own Rust Iceberg code, so this script asks Spark the same statements Sail is
asked, under the same probe keys, plus the rows Spark has an operation for and Sail does not.

THE SESSION IS bench.capability.engines.pyspark_iceberg's: the TPC-H Spark session (local[4],
Iceberg 1.12, storage through hadoop-azure's workload-identity provider), with no table cache, a
`race` catalog on the race proxy and a `vended` catalog that reads storage only with the
credentials the catalog vends.

DROP TABLE ... PURGE RUNS WITH `rest-catalog-purge` ON, new in Iceberg 1.12 (apache/iceberg#15614,
fixes #14743). Without it Spark deletes the files itself and sends purgeRequested=false; with it,
Spark sends purgeRequested=true and leaves the files to the catalog. The probe drops through the
race proxy, so the detail shows the DELETE request Spark actually sent.

EVERY PROBE CHECKS ITS EFFECT through pyiceberg, which reads what the CATALOG now says rather than
what Spark cached. Accepted with no effect is a no-op, not a yes. Every error Spark raises is a `no`
carrying its full message, so the log says whose limit it is.
"""

from __future__ import annotations

import contextlib
import os
import sys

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
    MOR_DELETED,
    MOR_PROPERTIES,
    MOR_SEED,
    MOR_TABLE,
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
    aged_cutoff,
    aged_orphan,
    any_wanted,
    asked,
    branch_check,
    evolution_check,
    expired_files_probe,
    geography_gate,
    geography_probes,
    iceberg_schema,
    make_branch,
    merge_duplicates,
    merge_source,
    merge_without_files,
    mor_fixture,
    mor_read_check,
    namespaces_listed,
    orphan_check,
    partition_overwrite_check,
    partition_result,
    promotion_check,
    read_without_files,
    remove_data_files,
    remove_files_except_day,
    restage_aged,
    rows,
    same_table,
    stage_parquet,
    stats_layout,
    tables_listed,
    transform_case,
    truncate_kind,
    type_result,
    verdict,
    wanted,
    write_stats_files,
)
from isolation_duckdb import MERGE_NEW_KEY, race_probe

from bench import auth, scrub
from bench.capability.engines.pyspark_iceberg import PysparkCapability
from bench.capability.race import RaceProxy
from bench.config import Config

CATALOG = "onelake"
# What INSERT OVERWRITE and CREATE OR REPLACE TABLE ... AS leave in the table.
NEW_ROWS = [(7, 70), (8, 80)]
SEED = [(1, 10), (2, 20), (3, 30)]
# The merge-on-read rows Sail is asked; Spark writes both modes, copy-on-write by default.
MOR = (
    "TBLPROPERTIES ('write.delete.mode' = 'merge-on-read', "
    "'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read')"
)


def _one_line(text: object, limit: int = 700) -> str:
    flat = " ".join(scrub.scrub(text).split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _say(text: object) -> None:
    print(scrub.scrub(text), flush=True)


# Column type and literal for each TYPE_EXPECTED case. Spark SQL has no UUID type; the create
# carries `UUID` anyway, so the answer is the parser's own.
TYPES = {
    "decimal": ("DECIMAL(10, 2)", "CAST('12.34' AS DECIMAL(10, 2))"),
    "date": ("DATE", "DATE '2026-01-02'"),
    "timestamp": ("TIMESTAMP_NTZ", "TIMESTAMP_NTZ '2026-01-02 03:04:05.123456'"),
    "timestamptz": ("TIMESTAMP", "TIMESTAMP '2026-01-02 03:04:05.123456'"),
    "uuid": ("UUID", "'6f1c2d3e-4b5a-4c6d-8e7f-0123456789ab'"),
    "binary": ("BINARY", "X'0102'"),
    "struct": ("STRUCT<a: BIGINT, b: STRING>", "named_struct('a', CAST(1 AS BIGINT), 'b', 'x')"),
    "list": ("ARRAY<BIGINT>", "CAST(array(1, 2, 3) AS ARRAY<BIGINT>)"),
    "map": ("MAP<STRING, BIGINT>", "map('k', CAST(1 AS BIGINT))"),
}


def _transform_sql(kind: str) -> tuple[str, str, str]:
    """(columns, partition transform, INSERT's SELECT) for one transform_case."""
    if kind == "bucket":
        columns, part, cast = "id BIGINT, x BIGINT", "bucket(4, id)", "CAST(x AS BIGINT)"
        values = [f"({i}, {v})" for i, v in TRANSFORM_ROWS["bucket"]]
    elif kind == "truncate":
        columns, part, cast = "id BIGINT, x STRING", "truncate(2, x)", "x"
        values = [f"({i}, '{v}')" for i, v in TRANSFORM_ROWS["truncate"]]
    else:
        columns, part, cast = (
            "id BIGINT, x TIMESTAMP_NTZ",
            f"{kind}s(x)",
            "CAST(x AS TIMESTAMP_NTZ)",
        )
        values = [f"({i}, '{v}')" for i, v in TRANSFORM_ROWS["temporal"]]
    select = (
        f"SELECT CAST(id AS BIGINT) AS id, {cast} AS x FROM VALUES {', '.join(values)} AS s(id, x)"
    )
    return columns, part, select


def _select(pairs) -> str:
    """A SELECT yielding BIGINT (id, v) rows, so no insert depends on implicit casts."""
    values = ", ".join(f"({i}, {v})" for i, v in pairs)
    return (
        f"SELECT CAST(id AS BIGINT) AS id, CAST(v AS BIGINT) AS v FROM VALUES {values} AS s(id, v)"
    )


class SparkCapability:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.engine = PysparkCapability(cfg)
        self.spark = None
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
        self.namespaces: list[str] = []
        self._catalog = None
        self.proxy = None

    # -- helpers -----------------------------------------------------------------------------

    def sql(self, statement: str) -> list[tuple]:
        """One statement. Spark's own `no` becomes `Refused`, carrying its message."""
        _say(f"       > {_one_line(statement, 300)}")
        try:
            return [tuple(row) for row in self.spark.sql(statement).collect()]
        except Exception as exc:  # noqa: BLE001 - every Spark error is an answer
            raise Refused(_one_line(f"{type(exc).__name__}: {exc}")) from None

    def name(self, what: str) -> str:
        return f"sp_{self.run}_{what}"

    def t(self, table: str, ns: str | None = None) -> str:
        return f"{CATALOG}.`{ns or self.ns}`.`{table}`"

    def ident(self, table: str) -> str:
        """The `ns.table` string Iceberg's CALL procedures take."""
        return f"{self.ns}.{table}"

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

    def _spark_rows(self, table: str, cols: str = "id, v"):
        try:
            return [
                tuple(r)
                for r in self.spark.sql(f"SELECT {cols} FROM {self.t(table)} ORDER BY id").collect()
            ]
        except Exception as exc:  # noqa: BLE001 - a read-back must not decide the answer
            return f"Spark could not read it back: {_one_line(exc, 300)}"

    def _expect(self, table: str, expected: list[tuple], what: str, cols=("id", "v")) -> str:
        """pyiceberg decides, because it reads the catalog; Spark's own read is reported beside."""
        py = self._py_rows(table, cols)
        spark = self._spark_rows(table, ", ".join(cols))
        if py != expected:
            raise NoOp(
                f"{what} returned success; expected {expected}, pyiceberg reads {py}, "
                f"Spark reads {spark}"
            )
        agree = "Spark agrees" if spark == py else f"Spark reads {spark}"
        return f"{what}: pyiceberg reads {py}; {agree}"

    def _delete_files(self, table: str) -> str:
        """What kind of delete files the current snapshot carries, read from its manifests."""
        try:
            tbl = self.iceberg(table)
            kinds: dict[str, int] = {}
            for manifest in tbl.current_snapshot().manifests(tbl.io):
                for entry in manifest.fetch_manifest_entry(tbl.io, discard_deleted=True):
                    kind = entry.data_file.content.name.lower()
                    if kind != "data":
                        kinds[kind] = kinds.get(kind, 0) + 1
            return ", ".join(f"{n} {k}" for k, n in sorted(kinds.items())) or "no delete files"
        except Exception as exc:  # noqa: BLE001 - informational only
            return f"delete files unreadable: {_one_line(exc, 200)}"

    def _create(self, what: str, columns: str = "id BIGINT, v BIGINT", tail: str = "") -> str:
        table = self.name(what)
        self.sql(f"CREATE TABLE {self.t(table)} ({columns}) USING iceberg {tail}")
        self.created.append(table)
        return table

    def _fresh(self, what: str, tail: str = "") -> str:
        """A table holding SEED, made the way the create probe proved works."""
        if not self.can_create:
            raise Skip("no table could be created, so there is nothing to write to")
        try:
            table = self._create(what, tail=tail)
            self.sql(f"INSERT INTO {self.t(table)} {_select(SEED)}")
        except Refused as exc:
            raise Skip(f"could not seed the table: {exc}") from None
        return table

    def _partitioned(self, what: str) -> str:
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create(what, "id BIGINT, v BIGINT, p STRING", "PARTITIONED BY (p)")
        self.sql(
            f"INSERT INTO {self.t(table)} SELECT CAST(id AS BIGINT), CAST(v AS BIGINT), p "
            f"FROM VALUES (1, 10, 'a'), (2, 20, 'a'), (3, 30, 'b') AS s(id, v, p)"
        )
        return table

    # -- session -----------------------------------------------------------------------------

    def session(self) -> str:
        # A second catalog, `race`, on the race proxy, for the concurrency probes and the drop.
        self.proxy = RaceProxy().start()
        self.engine.setup(race_endpoint=self.proxy.endpoint)
        self.spark = self.engine.session
        self.version = self.engine.version
        listed = (self.ns,) in self.pyiceberg().list_namespaces()
        return f"pyspark {self.version}; {NAMESPACE} {'listed' if listed else 'NOT listed'}"

    # -- create ------------------------------------------------------------------------------

    def create_table(self) -> str:
        table = self._create("base")
        self.can_create = True
        tbl = self.iceberg(table)
        ids = [f.field_id for f in tbl.schema().fields]
        return f"field ids {ids}, format-version {tbl.metadata.format_version}"

    def create_if_not_exists(self) -> str:
        table = self._fresh("ine")
        self.sql(
            f"CREATE TABLE IF NOT EXISTS {self.t(table)} (id BIGINT, v BIGINT, extra BIGINT) "
            f"USING iceberg"
        )
        names = [f.name for f in self.iceberg(table).schema().fields]
        rows = self._py_rows(table)
        if "extra" in names or rows != SEED:
            raise NoOp(f"IF NOT EXISTS replaced the existing table: columns {names}, rows {rows}")
        return f"accepted, the existing table untouched: columns {names}, rows {rows}"

    def ctas(self) -> str:
        table = self.name("ctas")
        self.created.append(table)
        self.sql(f"CREATE TABLE {self.t(table)} USING iceberg AS {_select(SEED)}")
        return self._expect(table, SEED, "CTAS")

    def partitioned(self) -> str:
        table = self._partitioned("part")
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("PARTITIONED BY returned success and the spec is empty")
        files = len(list(self.iceberg(table).scan().plan_files()))
        return f"spec {spec}; 3 rows over 2 partitions wrote {files} data file(s)"

    def _transform(self, kind: str) -> tuple[str, str, str]:
        columns, part, select = _transform_sql(kind)
        _, _, parts = transform_case(kind)
        try:
            table = self._create(f"tr_{kind}", columns, f"PARTITIONED BY ({part})")
            self.sql(f"INSERT INTO {self.t(table)} {select}")
        except Refused as exc:
            return kind, REFUSED, str(exc)
        return partition_result(self.iceberg(table), kind, parts)

    def _transforms(self, kinds) -> str:
        if not self.can_create:
            raise Skip("no table could be created")
        return verdict([self._transform(kind) for kind in kinds])

    def partition_bucket(self) -> str:
        return self._transforms(["bucket"])

    def partition_truncate(self) -> str:
        return self._transforms(["truncate"])

    def partition_temporal(self) -> str:
        return self._transforms(TEMPORAL)

    def _typed(self, name: str) -> tuple[str, str, str]:
        column, literal = TYPES[name]
        try:
            table = self._create(f"type_{name}", f"id BIGINT, x {column}")
            self.sql(f"INSERT INTO {self.t(table)} SELECT CAST(1 AS BIGINT) AS id, {literal} AS x")
        except Refused as exc:
            return name, REFUSED, str(exc)
        return type_result(self.iceberg(table), name)

    def _types(self, names) -> str:
        if not self.can_create:
            raise Skip("no table could be created")
        return verdict([self._typed(name) for name in names])

    def types_scalar(self) -> str:
        return self._types(SCALAR_TYPES)

    def types_nested(self) -> str:
        return self._types(NESTED_TYPES)

    def sort_order(self) -> str:
        table = self._fresh("sorted")
        self.sql(f"ALTER TABLE {self.t(table)} WRITE ORDERED BY id")
        if not self.iceberg(table).sort_order().fields:
            raise NoOp("WRITE ORDERED BY returned success and the table has no sort order")
        return "sort order set"

    # -- write -------------------------------------------------------------------------------

    def insert_into(self) -> str:
        table = self._fresh("insert")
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
        return self._expect(table, SEED[1:], "DELETE")

    def delete_mor(self) -> str:
        table = self._fresh("delmor", MOR)
        self.sql(f"DELETE FROM {self.t(table)} WHERE id = CAST(1 AS BIGINT)")
        return (
            f"{self._expect(table, SEED[1:], 'merge-on-read DELETE')}; {self._delete_files(table)}"
        )

    def merge_delete_mor(self) -> str:
        """A DELETE written as a MERGE, on a merge-on-read table."""
        table = self._fresh("mrgdelmor", MOR)
        self.sql(
            f"MERGE INTO {self.t(table)} t USING ({_select([(1, 0)])}) s "
            f"ON t.id = s.id WHEN MATCHED THEN DELETE"
        )
        return (
            f"{self._expect(table, SEED[1:], 'merge-on-read MERGE ... WHEN MATCHED THEN DELETE')}; "
            f"{self._delete_files(table)}"
        )

    def merge_mor(self) -> str:
        table = self._fresh("mergemor", MOR)
        self.sql(
            f"MERGE INTO {self.t(table)} t USING ({_select([(1, 777), (9, 90)])}) s "
            f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v "
            f"WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
        )
        return (
            self._expect(table, [(1, 777), (2, 20), (3, 30), (9, 90)], "merge-on-read MERGE INTO")
            + f"; {self._delete_files(table)}"
        )

    def update(self) -> str:
        table = self._fresh("update")
        self.sql(f"UPDATE {self.t(table)} SET v = 999 WHERE id = 1")
        return self._expect(table, [(1, 999), (2, 20), (3, 30)], "UPDATE")

    def _merge(self, what: str, action: str, expected: list, label: str) -> str:
        """One MERGE with a single action, source (1, 777), (9, 90): DuckDB's same four."""
        table = self._fresh(what)
        self.sql(
            f"MERGE INTO {self.t(table)} t USING ({_select([(1, 777), (9, 90)])}) s "
            f"ON t.id = s.id {action}"
        )
        return self._expect(table, expected, label)

    def merge_update_only(self) -> str:
        return self._merge(
            "mergeupd",
            "WHEN MATCHED THEN UPDATE SET t.v = s.v",
            [(1, 777), (2, 20), (3, 30)],
            "MERGE, UPDATE only",
        )

    def merge_delete_only(self) -> str:
        return self._merge(
            "mergedel", "WHEN MATCHED THEN DELETE", [(2, 20), (3, 30)], "MERGE, DELETE only"
        )

    def merge_insert_only(self) -> str:
        return self._merge(
            "mergeins",
            "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
            SEED + [(9, 90)],
            "MERGE, INSERT only",
        )

    def merge_by_source_only(self) -> str:
        return self._merge(
            "mergesrconly",
            "WHEN NOT MATCHED BY SOURCE THEN DELETE",
            [(1, 10)],
            "MERGE, NOT MATCHED BY SOURCE DELETE only",
        )

    def truncate(self) -> str:
        table = self._fresh("truncate")
        self.sql(f"TRUNCATE TABLE {self.t(table)}")
        result = self._expect(table, [], "TRUNCATE")
        return f"{result}; {truncate_kind(self.iceberg(table))}"

    def insert_overwrite(self) -> str:
        table = self._fresh("overwrite")
        uuid = self.iceberg(table).metadata.table_uuid
        before = len(self._snapshots(table))
        self.sql(f"INSERT OVERWRITE {self.t(table)} {_select([(7, 70), (8, 80)])}")
        snapshots = self._snapshots(table)
        summary = snapshots[-1].summary
        operation = summary.operation.value if summary is not None else "?"
        result = self._expect(table, [(7, 70), (8, 80)], "INSERT OVERWRITE")
        result = same_table(self.iceberg(table), uuid, result)
        return f"{result}; {len(snapshots) - before} snapshot(s), operation {operation}"

    def create_or_replace(self) -> str:
        """CREATE OR REPLACE TABLE ... AS over an existing table: the same table (its uuid kept),
        holding only the new rows. A drop and a fresh create is not a replace."""
        table = self._fresh("replace")
        uuid = self.iceberg(table).metadata.table_uuid
        self.sql(f"CREATE OR REPLACE TABLE {self.t(table)} USING iceberg AS {_select(NEW_ROWS)}")
        result = self._expect(table, NEW_ROWS, "CREATE OR REPLACE TABLE ... AS")
        if self.iceberg(table).metadata.table_uuid != uuid:
            raise Refused(f"{result}, but as a NEW table: dropped and re-created, not replaced")
        return f"{result}; same table"

    # -- schema ------------------------------------------------------------------------------

    def add_column(self) -> str:
        table = self._fresh("addcol")
        self.sql(f"ALTER TABLE {self.t(table)} ADD COLUMN w BIGINT")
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
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("promote", "id BIGINT, c INT")
        self.sql(f"INSERT INTO {self.t(table)} SELECT CAST(1 AS BIGINT) AS id, CAST(7 AS INT) AS c")
        self.sql(f"ALTER TABLE {self.t(table)} ALTER COLUMN c TYPE BIGINT")
        return promotion_check(self.iceberg(table))

    def partition_evolution(self) -> str:
        table = self._fresh("specevo")
        self.sql(f"ALTER TABLE {self.t(table)} ADD PARTITION FIELD bucket(4, id)")
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("returned success and the table is still unpartitioned")
        return f"spec now {spec}"

    def write_after_evolution(self) -> str:
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("evowrite")
        self.sql(f"INSERT INTO {self.t(table)} {_select(EVOLVE_FIRST)}")
        self.sql(f"ALTER TABLE {self.t(table)} ADD PARTITION FIELD bucket(4, id)")
        self.sql(f"INSERT INTO {self.t(table)} {_select(EVOLVE_THEN)}")
        count = self.sql(f"SELECT count(*) FROM {self.t(table)}")[0][0]
        return evolution_check(self.iceberg(table), count)

    def set_property(self) -> str:
        table = self._fresh("props")
        self.sql(f"ALTER TABLE {self.t(table)} SET TBLPROPERTIES ('probed-at' = '{self.run}')")
        if self.iceberg(table).properties.get("probed-at") != self.run:
            raise NoOp("returned success and the property is not on the table")
        return "the property is on the table"

    # -- read --------------------------------------------------------------------------------

    def time_travel(self) -> str:
        table = self._fresh("travel")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        first = self._snapshots(table)[0].snapshot_id
        rows = self.sql(f"SELECT count(*) FROM {self.t(table)} VERSION AS OF {first}")
        if rows[0][0] != 3:
            raise NoOp(f"VERSION AS OF the first snapshot reads {rows[0][0]} rows, not 3")
        return "VERSION AS OF the first snapshot reads 3 rows (the table has 4)"

    def metadata_tables(self) -> str:
        table = self._fresh("inspect")
        rows = self.sql(f"SELECT count(*) FROM {self.t(table)}.snapshots")
        return f"t.snapshots reads {rows[0][0]} snapshot(s)"

    def _stats_table(self, what: str, partitioned: bool = False) -> str:
        """harness.STATS_FILES, written by pyiceberg: four files with known min/max bounds."""
        table = self.name(what)
        self.pyiceberg().create_table((self.ns, table), **stats_layout(partitioned))
        self.created.append(table)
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
                    f"ON t.id = s.id AND t.d = s.d{scope} WHEN MATCHED THEN UPDATE SET t.v = s.v "
                    "WHEN NOT MATCHED THEN INSERT (id, v, d) VALUES (s.id, s.v, s.d)"
                )
            return (
                f"MERGE INTO {self.t(table)} t USING ({_select(pairs)}) s "
                f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v "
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
                "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v "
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
        replaced. Spark's dynamic overwrite mode, which Iceberg's docs recommend."""
        table = self._stats_table("povw", True)
        source = merge_source(OVERWRITE_DAY)
        self.sql("SET spark.sql.sources.partitionOverwriteMode=dynamic")
        try:
            self.sql(f"INSERT OVERWRITE {self.t(table)} {source}")
        finally:
            self.sql("SET spark.sql.sources.partitionOverwriteMode=static")
        return partition_overwrite_check(self.iceberg(table), "INSERT OVERWRITE")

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
        lo, hi = (f"TIMESTAMP_NTZ '{TS_FROM}'", f"TIMESTAMP_NTZ '{TS_TO}'")
        return read_without_files(
            f"SELECT sum(v) WHERE ts in day {TS_DAY}",
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)} WHERE ts >= {lo} AND ts < {hi}"),
            TS_EXPECTED,
            lambda: self.sql(f"SELECT sum(v) FROM {self.t(table)}"),
            gone,
        )

    def read_geography(self) -> str:
        self.sql("SET spark.sql.geospatial.enabled=true")
        return geography_gate(
            self,
            "CREATE TABLE {t} (id BIGINT, g GEOGRAPHY(4326)) USING iceberg "
            "TBLPROPERTIES ('format-version'='3')",
            "INSERT INTO {t} VALUES "
            "(1, st_geogfromwkb(X'010100000000000000004052c00000000000004440')), "
            "(2, st_geogfromwkb(X'01010000000000000000e0624000000000008040c0')), (3, NULL)",
            upgrade="ALTER TABLE {t} SET TBLPROPERTIES ('format-version'='3')",
        )

    def read_mor_deletes(self) -> str:
        """Spark writes the table once (pyiceberg seeds it, a merge-on-read DELETE adds position
        delete files) and keeps it; every engine then reads it."""
        cat = self.pyiceberg()
        if not cat.table_exists((self.ns, MOR_TABLE)):
            tbl = cat.create_table(
                (self.ns, MOR_TABLE), schema=iceberg_schema(), properties=MOR_PROPERTIES
            )
            tbl.append(rows(MOR_SEED))
            ids = ", ".join(str(i) for i in MOR_DELETED)
            self.sql(f"DELETE FROM {self.t(MOR_TABLE)} WHERE id IN ({ids})")
        table = mor_fixture(cat, self.ns)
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
        """The branch as a write target. Iceberg's branch identifier, `<table>.branch_<name>`."""
        return f"{self.t(table)}.branch_{BRANCH}"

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
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.v = s.v "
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
        self.sql(
            f"CALL {CATALOG}.system.expire_snapshots(table => '{self.ident(table)}', "
            f"older_than => current_timestamp(), retain_last => 1)"
        )

    def expire_snapshots(self) -> str:
        table = self._fresh("expire")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(5, 50)])}")
        before = len(self._snapshots(table))
        self._expire(table)
        after = len(self._snapshots(table))
        if after >= before:
            raise NoOp(f"returned success and history went {before} -> {after}")
        return f"history {before} -> {after} snapshot(s)"

    def expire_deletes_files(self) -> str:
        """The files only expired snapshots reached are gone from storage (harness)."""
        return expired_files_probe(self, self.pyiceberg(), self._expire)

    def rewrite_data_files(self) -> str:
        table = self._fresh("compact")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        before = len(list(self.iceberg(table).scan().plan_files()))
        self.sql(
            f"CALL {CATALOG}.system.rewrite_data_files(table => '{self.ident(table)}', "
            f"options => map('rewrite-all', 'true'))"
        )
        after = len(list(self.iceberg(table).scan().plan_files()))
        if after >= before:
            raise NoOp(f"returned success and data files went {before} -> {after}")
        return self._expect(table, SEED + [(4, 40)], f"{before} -> {after} data file(s), data kept")

    def add_files(self) -> str:
        """Register a Parquet file no snapshot references (harness.stage_parquet)."""
        table = self._fresh("addfiles")
        folder = stage_parquet(self.iceberg(table))
        self.sql(f"CALL {CATALOG}.system.add_files('{self.ident(table)}', 'parquet.`{folder}`')")
        return self._expect(table, sorted(SEED + ADD_FILES_ROWS), "add_files")

    def remove_orphan_files(self) -> str:
        """Delete a file no snapshot references; the rows stay. Iceberg's procedure refuses an
        `older_than` under 24 hours ("may corrupt the table if other operations are writing"),
        so the file is one an earlier run staged (harness.aged_orphan)."""
        table, path, age = aged_orphan(self.pyiceberg(), self.ns, "spark", SEED)
        cutoff = aged_cutoff(self.sql("SELECT current_timestamp()")[0][0], age)
        try:
            self.sql(
                f"CALL {CATALOG}.system.remove_orphan_files(table => '{self.ident(table)}', "
                f"older_than => TIMESTAMP '{cutoff}')"
            )
            gone = orphan_check(self.iceberg(table), path)
            return self._expect(table, SEED, f"{gone} ({age / 3600:.0f} h old)")
        finally:
            restage_aged(self.pyiceberg(), self.ns, table)

    def rewrite_manifests(self) -> str:
        table = self._fresh("manifests")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        before = len(self._snapshots(table))
        self.sql(f"CALL {CATALOG}.system.rewrite_manifests('{self.ident(table)}')")
        if len(self._snapshots(table)) == before:
            raise NoOp("returned success and no new snapshot was committed")
        return "a new snapshot rewrote the manifests"

    # -- catalog -----------------------------------------------------------------------------

    def namespace_create(self) -> str:
        ns = self.name("ns")
        self.sql(f"CREATE SCHEMA {CATALOG}.`{ns}`")
        self.namespaces.append(ns)
        if (ns,) not in self.pyiceberg().list_namespaces():
            raise NoOp("CREATE SCHEMA returned success and pyiceberg does not list it")
        return f"`{ns}` created; pyiceberg lists it"

    def namespace_drop(self) -> str:
        if not self.namespaces:
            raise Skip("no namespace was created to drop")
        ns = self.namespaces[-1]
        self.sql(f"DROP SCHEMA {CATALOG}.`{ns}`")
        if (ns,) in self.pyiceberg().list_namespaces():
            raise NoOp("DROP SCHEMA returned success and pyiceberg still lists it")
        self.namespaces.remove(ns)
        return "the empty namespace is gone"

    def namespace_existing(self) -> str:
        self.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.`{self.ns}`")
        return f"accepted on the existing `{self.ns}`"

    def list_tables(self) -> str:
        """The engine's own listing of the probe namespace, against pyiceberg's."""
        statement = f"SHOW TABLES IN {CATALOG}.`{self.ns}`"
        return tables_listed(self.pyiceberg(), self.ns, statement, lambda: self.sql(statement))

    def list_namespaces(self) -> str:
        statement = f"SHOW NAMESPACES IN {CATALOG}"
        return namespaces_listed(self.ns, self.sql(statement), statement)

    def drop_purge(self) -> str:
        """Dropped through the `race` catalog, so the proxy shows the DELETE Spark sent: with
        rest-catalog-purge on it carries purgeRequested=true and Spark deletes no file itself."""
        table = self._fresh("droppable")
        tbl = self.iceberg(table)
        data = [task.file.file_path for task in tbl.scan().plan_files()]
        mark = len(self.proxy.deletes)
        self.sql(f"DROP TABLE race.`{self.ns}`.`{table}` PURGE")
        if self.pyiceberg().table_exists((self.ns, table)):
            raise NoOp("returned success and the catalog still has it")
        self.created.remove(table)
        sent = [
            f"{'purgeRequested=true' if 'purgeRequested=true' in path else 'no purge flag'} "
            f"({status})"
            for path, status in self.proxy.deletes[mark:]
            if path.split("?")[0].endswith(f"/tables/{table}")
        ]
        try:
            left = sum(1 for path in data if tbl.io.new_input(path).exists())
            files = f"{left} of {len(data)} data file(s) still in storage"
        except Exception as exc:  # noqa: BLE001 - informational
            files = f"could not check storage: {_one_line(scrub.scrub_exc(exc, 200), 200)}"
        return f"gone from the catalog; DELETE sent {', '.join(sent) or 'nothing seen'}; {files}"

    def _vended_keys(self, table: str) -> list[str]:
        """The storage keys in the FileIO Spark's `vended` catalog opens the table with: its config
        properties, and the REST `storage-credentials` Iceberg 1.12 hands ADLSFileIO apart from
        them. Key names only; a value is a credential."""
        from py4j.java_gateway import java_import

        jvm = self.spark._jvm
        java_import(jvm, "org.apache.iceberg.catalog.TableIdentifier")
        catalog = self.spark._jsparkSession.sessionState().catalogManager().catalog("vended")
        # parse, not of(): of() is varargs, which py4j cannot call with two strings.
        io = catalog.icebergCatalog().loadTable(jvm.TableIdentifier.parse(self.ident(table))).io()
        keys = [f"config {k}" for k in io.properties().keySet()]
        # py4j answers every attribute, so a FileIO without credentials() only shows on the call.
        with contextlib.suppress(Exception):
            for cred in io.credentials():
                keys += [f"storage-credentials {cred.prefix()} {k}" for k in cred.config().keySet()]
        return sorted(k for k in keys if "adls" in k.lower() or "storage-credentials" in k)

    def credential_vending(self) -> str:
        """Through the `vended` catalog only: its FileIO is ADLSFileIO, which never sees the
        hadoop-azure login, so a read and a write that land used what the catalog vends -- if a
        SAS is in that FileIO. Without one, ADLSFileIO falls back to an ambient Azure credential
        (the runner's az login), and a success proves nothing."""
        table = self._fresh("vended")
        where = f"vended.`{self.ns}`.`{table}`"
        keys = self._vended_keys(table)
        got = ", ".join(keys) or "no adls key"
        _say(f"       Spark's FileIO for the vended catalog holds: {got}")
        try:
            read = self.sql(f"SELECT count(*) FROM {where}")[0][0]
            self.sql(f"INSERT INTO {where} {_select([(4, 40)])}")
        except Refused as exc:
            raise Refused(f"Spark's FileIO holds {got}; {exc}") from None
        sas = [k for k in keys if "sas" in k.lower()]
        if not sas:
            raise Broken(f"read and wrote, but Spark's FileIO holds no vended SAS ({got})")
        return self._expect(
            table, SEED + [(4, 40)], f"ADLSFileIO with {sas[0]}, read {read} rows then INSERT"
        )

    # -- concurrency -------------------------------------------------------------------------

    def _race(self, key: str, statement: str) -> str:
        """pyiceberg makes and seeds the table; Spark writes through the `race` catalog, whose
        commit bench.capability.race holds until pyiceberg's has landed."""
        if self.spark is None:
            raise Skip("no Spark session")
        table = self.name(key)
        self.pyiceberg().create_table((self.ns, table), schema=iceberg_schema())
        self.created.append(table)
        self.iceberg(table).append(rows(SEED))
        raced = f"race.`{self.ns}`.`{table}`"
        return race_probe(
            key, self.pyiceberg(), self.proxy, table, lambda: self.sql(statement.format(t=raced))
        )

    def race_append(self) -> str:
        return self._race("race_append", "INSERT INTO {t} " + _select([(5, 50)]))

    def race_delete(self) -> str:
        return self._race("race_delete", "DELETE FROM {t} WHERE id = 1")

    def race_update(self) -> str:
        return self._race("race_update", "UPDATE {t} SET v = v + 1 WHERE id = 2")

    def race_merge(self) -> str:
        return self._race("race_merge", MERGE_NEW_KEY)

    # -- teardown ----------------------------------------------------------------------------

    def drop_everything(self) -> None:
        if not (self.created or self.namespaces):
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
        for ns in self.namespaces:
            try:
                self.pyiceberg().drop_namespace(ns)
            except Exception as exc:  # noqa: BLE001
                left.append(f"namespace {ns} ({_one_line(exc, 80)})")
        print(f"\ndropped {dropped} probe table(s)" + (f"; left behind {left}" if left else ""))


PROBES = [
    ("session", "Spark starts and attaches the REST catalog", "session"),
    ("create", "CREATE TABLE ... USING iceberg", "create_table"),
    ("create", "CREATE TABLE IF NOT EXISTS on an existing table", "create_if_not_exists"),
    ("create", "CREATE TABLE ... AS SELECT", "ctas"),
    ("create", "PARTITIONED BY (p), then INSERT", "partitioned"),
    ("create", "ALTER TABLE ... WRITE ORDERED BY (sort order)", "sort_order"),
    ("create", "PARTITIONED BY (bucket(4, id)), then INSERT", "partition_bucket"),
    ("create", "PARTITIONED BY (truncate(2, x)), then INSERT", "partition_truncate"),
    ("create", "PARTITIONED BY years / months / days / hours, then INSERT", "partition_temporal"),
    ("create", "types: decimal, date, timestamp, timestamptz, uuid, binary", "types_scalar"),
    ("create", "nested types: struct, list, map", "types_nested"),
    ("write", "INSERT INTO", "insert_into"),
    ("write", "INSERT INTO ... SELECT", "insert_select"),
    ("write", "DELETE FROM", "delete_from"),
    ("write", "DELETE FROM, merge-on-read table", "delete_mor"),
    ("write", "UPDATE", "update"),
    ("write", "MERGE, UPDATE only", "merge_update_only"),
    ("write", "MERGE, DELETE only", "merge_delete_only"),
    ("write", "MERGE, INSERT only", "merge_insert_only"),
    ("write", "MERGE, NOT MATCHED BY SOURCE DELETE only", "merge_by_source_only"),
    ("write", "MERGE INTO, merge-on-read table", "merge_mor"),
    ("write", "MERGE ... WHEN MATCHED THEN DELETE, merge-on-read table", "merge_delete_mor"),
    ("write", "TRUNCATE TABLE", "truncate"),
    ("write", "INSERT OVERWRITE, whole table", "insert_overwrite"),
    ("write", "CREATE OR REPLACE TABLE ... AS", "create_or_replace"),
    ("schema", "ALTER TABLE ADD COLUMN", "add_column"),
    ("schema", "ALTER TABLE DROP COLUMN", "drop_column"),
    ("schema", "ALTER TABLE RENAME COLUMN", "rename_column"),
    ("schema", "ALTER COLUMN c TYPE BIGINT (int -> long)", "type_promotion"),
    ("schema", "ALTER TABLE ADD PARTITION FIELD (partition evolution)", "partition_evolution"),
    ("schema", "INSERT, ADD PARTITION FIELD, INSERT", "write_after_evolution"),
    ("schema", "ALTER TABLE SET TBLPROPERTIES", "set_property"),
    ("read", "time travel, VERSION AS OF", "time_travel"),
    ("read", "metadata tables (t.snapshots)", "metadata_tables"),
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
    ("maintenance", "CALL system.expire_snapshots", "expire_snapshots"),
    ("maintenance", "CALL system.expire_snapshots: freed files deleted", "expire_deletes_files"),
    ("maintenance", "CALL system.rewrite_data_files (compaction)", "rewrite_data_files"),
    ("maintenance", "CALL system.rewrite_manifests", "rewrite_manifests"),
    ("maintenance", "CALL system.add_files", "add_files"),
    ("maintenance", "CALL system.remove_orphan_files", "remove_orphan_files"),
    ("catalog", "CREATE SCHEMA (namespace)", "namespace_create"),
    ("catalog", "DROP SCHEMA (namespace)", "namespace_drop"),
    ("catalog", "CREATE SCHEMA IF NOT EXISTS, existing namespace", "namespace_existing"),
    ("catalog", "list tables of a namespace in SQL", "list_tables"),
    ("catalog", "list the catalog's namespaces in SQL", "list_namespaces"),
    ("catalog", "DROP TABLE ... PURGE, rest-catalog-purge on", "drop_purge"),
    ("catalog", "read and INSERT with only the vended credentials", "credential_vending"),
    ("concurrency", "INSERT INTO; B appends between Spark's read and commit", "race_append"),
    ("concurrency", "DELETE id 1; B appends", "race_delete"),
    ("concurrency", "UPDATE v = v + 1 on id 2; B appends", "race_update"),
    ("concurrency", "MERGE of new id 4; B inserts id 4 first", "race_merge"),
]


def write_step_summary(probe: SparkCapability) -> None:
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if not target:
        return
    counts = probe.report.tally()
    lines = [
        "## OneLake Iceberg REST catalog, asked by Spark",
        "",
        f"{counts[SUPPORTED]} supported · {counts[REFUSED]} refused · "
        f"{counts[NOOP]} accepted then ignored · "
        f"{counts[SKIPPED]} skipped · {counts[BROKEN]} could not be asked",
        "",
        *probe.report.markdown(),
        "",
        f"pyspark `{probe.version}` · namespace `{probe.ns}` · run `{probe.run}`",
    ]
    with open(target, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main() -> int:
    probes = geography_probes(PROBES)
    if not any_wanted(probes):
        print(f"this run asks none of {', '.join(sorted(asked()))} of this client")
        return 0
    cfg = Config.from_env()
    probe = SparkCapability(cfg)
    print(f"workspace {cfg.workspace_id}  lakehouse {cfg.lakehouse_id}  namespace {NAMESPACE}")

    try:
        for group, question, method in probes:
            if not wanted(method):
                continue
            ok = probe.report.run(group, question, getattr(probe, method))
            if not ok and method == "session":
                print("\nstopped: no Spark session, so nothing below could be asked")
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
    probe.report.save("spark", probe.version)
    return 0


if __name__ == "__main__":
    code = main()
    sys.stdout.flush()
    # A py4j or JVM thread that close() left behind would hold a plain exit until the job
    # timeout. The findings are already printed and summarised.
    os._exit(code)
