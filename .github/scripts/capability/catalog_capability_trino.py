"""What the OneLake Iceberg REST catalog lets Trino do.

Trino's Iceberg connector is built on the Iceberg Java library, like Spark, but every statement is
Trino's own SQL and planning: the column is Trino's answer, not a copy of Spark's.

THE SERVER IS bench.trino's: the official image, one JVM, storage through Trino's native Azure
filesystem on the runner's workload identity. The catalog is created here in SQL, with two
settings the probes need and the benchmark's catalog does not carry:

  * `iceberg.rest-catalog.server-assigned-table-location-enabled` (Trino 484, trinodb/trino#30438):
    Trino sends no location and the catalog assigns it, so a CREATE TABLE or CTAS is not staged.
    Without it every create is staged, and the catalog refuses the commit that finishes it.
  * `iceberg.expire-snapshots.min-retention = 0s`, so expire_snapshots may expire anything, and
    `iceberg.remove-orphan-files.min-retention = 0s`, so remove_orphan_files takes a new file.

No file cache, so a probe that deletes data files from storage is never answered from local disk.
Every session writes with extended statistics off: Trino's default puts Puffin statistics into
the commit, and the catalog refuses that commit with a bare 400.

EVERY PROBE CHECKS ITS EFFECT through pyiceberg, which reads what the CATALOG now says rather
than what Trino cached. Accepted with no effect is a no-op, not a yes. Every error Trino raises
is a `no` carrying its full message, so the log says whose limit it is.

PYICEBERG READS TRINO'S DELETE FILES PLAINLY here. pyiceberg asks pyarrow for a position-delete
file's `file_path` column as a dictionary, Trino writes that column DELTA_LENGTH_BYTE_ARRAY, and
pyarrow cannot dictionary-decode that encoding: "Not yet implemented: DecodeArrow of
DictAccumulator for DeltaLengthByteArrayDecoder". The file is valid Parquet, so the check reads
it without the dictionary (`_read_deletes_plain`), and Trino is judged on what it wrote.
"""

from __future__ import annotations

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
    namespaces_listed,
    orphan_check,
    partition_overwrite_check,
    partition_result,
    promotion_check,
    read_without_files,
    remove_data_files,
    remove_files_except_day,
    rows,
    stage_orphan,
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
from isolation_duckdb import race_probe

from bench import auth, scrub, trino
from bench.capability.race import RaceProxy
from bench.config import ICEBERG_ENDPOINT, Config

CATALOG = "onelake"
# What INSERT OVERWRITE and CREATE OR REPLACE TABLE ... AS leave in the table.
NEW_ROWS = [(7, 70), (8, 80)]
SEED = [(1, 10), (2, 20), (3, 30)]


def _read_deletes_plain(io, data_file):
    """pyiceberg's _read_deletes for a Parquet position-delete file, without asking for
    `file_path` as a dictionary (module docstring)."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from pyiceberg.manifest import FileFormat

    if data_file.file_format != FileFormat.PARQUET:
        return _READ_DELETES(io, data_file)
    with io.new_input(data_file.file_path).open() as handle:
        table = pq.read_table(handle)
    return {
        path: table.filter(pc.equal(table["file_path"], path)).column("pos")
        for path in pc.unique(table["file_path"]).to_pylist()
    }


def _patch_pyiceberg() -> None:
    global _READ_DELETES
    from pyiceberg.io import pyarrow as pyiceberg_arrow

    _READ_DELETES = pyiceberg_arrow._read_deletes
    pyiceberg_arrow._read_deletes = _read_deletes_plain


_READ_DELETES = None


def _one_line(text: object, limit: int = 700) -> str:
    flat = " ".join(scrub.scrub(text).split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _say(text: object) -> None:
    print(scrub.scrub(text), flush=True)


# Column type and literal for each TYPE_EXPECTED case.
TYPES = {
    "decimal": ("DECIMAL(10, 2)", "DECIMAL '12.34'"),
    "date": ("DATE", "DATE '2026-01-02'"),
    "timestamp": ("TIMESTAMP(6)", "TIMESTAMP '2026-01-02 03:04:05.123456'"),
    "timestamptz": ("TIMESTAMP(6) WITH TIME ZONE", "TIMESTAMP '2026-01-02 03:04:05.123456 UTC'"),
    "uuid": ("UUID", "UUID '6f1c2d3e-4b5a-4c6d-8e7f-0123456789ab'"),
    "binary": ("VARBINARY", "X'0102'"),
    "struct": ("ROW(a BIGINT, b VARCHAR)", "CAST(ROW(1, 'x') AS ROW(a BIGINT, b VARCHAR))"),
    "list": ("ARRAY(BIGINT)", "CAST(ARRAY[1, 2, 3] AS ARRAY(BIGINT))"),
    "map": ("MAP(VARCHAR, BIGINT)", "MAP(ARRAY['k'], ARRAY[BIGINT '1'])"),
}


def _transform_sql(kind: str) -> tuple[str, str, str]:
    """(columns, partition transform, INSERT's SELECT) for one transform_case."""
    if kind == "bucket":
        columns, part = "id BIGINT, x BIGINT", "bucket(id, 4)"
        values = [f"({i}, {v})" for i, v in TRANSFORM_ROWS["bucket"]]
        select = f"SELECT CAST(id AS BIGINT), CAST(x AS BIGINT) FROM (VALUES {', '.join(values)})"
    elif kind == "truncate":
        columns, part = "id BIGINT, x VARCHAR", "truncate(x, 2)"
        values = [f"({i}, '{v}')" for i, v in TRANSFORM_ROWS["truncate"]]
        select = f"SELECT CAST(id AS BIGINT), x FROM (VALUES {', '.join(values)})"
    else:
        columns, part = "id BIGINT, x TIMESTAMP(6)", f"{kind}(x)"
        values = [f"({i}, TIMESTAMP '{v}')" for i, v in TRANSFORM_ROWS["temporal"]]
        select = f"SELECT CAST(id AS BIGINT), x FROM (VALUES {', '.join(values)})"
    return columns, part, select + " AS s(id, x)"


def _select(pairs) -> str:
    """A SELECT yielding BIGINT (id, v) rows, so no insert depends on implicit casts."""
    values = ", ".join(f"({i}, {v})" for i, v in pairs)
    cols = "CAST(id AS BIGINT) AS id, CAST(v AS BIGINT) AS v"
    return f"SELECT {cols} FROM (VALUES {values}) AS s(id, v)"


class TrinoCapability:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.conn = None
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
        """One statement. Trino's own `no` becomes `Refused`, carrying its cause chain: the
        message alone is often only the outermost wrapper."""
        from trino.exceptions import TrinoQueryError

        _say(f"       > {_one_line(statement, 300)}")
        cur = self.conn.cursor()
        try:
            cur.execute(statement)
            return [tuple(row) for row in cur.fetchall()]
        except TrinoQueryError as exc:
            chain, info = [], exc.failure_info or {}
            while info:
                chain.append(f"{info.get('type')}: {info.get('message')}")
                info = info.get("cause") or {}
            raise Refused(_one_line(" <- ".join(chain) or str(exc))) from None
        except Exception as exc:  # noqa: BLE001 - every Trino error is an answer
            raise Refused(_one_line(f"{type(exc).__name__}: {exc}")) from None

    def name(self, what: str) -> str:
        return f"tr_{self.run}_{what}"

    def t(self, table: str, ns: str | None = None, catalog: str = CATALOG) -> str:
        return f'{catalog}."{ns or self.ns}"."{table}"'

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

    def _trino_rows(self, table: str, cols: str = "id, v"):
        try:
            cur = self.conn.cursor()
            cur.execute(f"SELECT {cols} FROM {self.t(table)} ORDER BY id")
            return [tuple(r) for r in cur.fetchall()]
        except Exception as exc:  # noqa: BLE001 - a read-back must not decide the answer
            return f"Trino could not read it back: {_one_line(exc, 300)}"

    def _expect(self, table: str, expected: list[tuple], what: str, cols=("id", "v")) -> str:
        """pyiceberg decides, because it reads the catalog; Trino's own read is reported beside."""
        py = self._py_rows(table, cols)
        own = self._trino_rows(table, ", ".join(cols))
        if py != expected:
            raise NoOp(
                f"{what} returned success; expected {expected}, pyiceberg reads {py}, "
                f"Trino reads {own}"
            )
        agree = "Trino agrees" if own == py else f"Trino reads {own}"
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
        self.sql(f"CREATE TABLE {self.t(table)} ({columns}) {tail}")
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
        table = self._create(
            what, "id BIGINT, v BIGINT, p VARCHAR", "WITH (partitioning = ARRAY['p'])"
        )
        self.sql(
            f"INSERT INTO {self.t(table)} SELECT CAST(id AS BIGINT), CAST(v AS BIGINT), p "
            f"FROM (VALUES (1, 10, 'a'), (2, 20, 'a'), (3, 30, 'b')) AS s(id, v, p)"
        )
        return table

    # -- session -----------------------------------------------------------------------------

    def _catalog_ddl(self, name: str, uri: str, token: str) -> None:
        trino.create_catalog(
            self.conn,
            name,
            "iceberg",
            {
                "iceberg.catalog.type": "rest",
                "iceberg.rest-catalog.uri": uri,
                "iceberg.rest-catalog.warehouse": self.cfg.warehouse,
                "iceberg.rest-catalog.security": "OAUTH2",
                "iceberg.rest-catalog.oauth2.token": token,
                "iceberg.rest-catalog.vended-credentials-enabled": "false",
                "iceberg.rest-catalog.case-insensitive-name-matching": "true",
                "iceberg.rest-catalog.server-assigned-table-location-enabled": "true",
                "iceberg.expire-snapshots.min-retention": "0s",
                "iceberg.remove-orphan-files.min-retention": "0s",
                # add_files is off by default ("add_files procedure is disabled").
                "iceberg.add-files-procedure.enabled": "true",
                # extra_properties takes only the keys listed here.
                "iceberg.allowed-extra-properties": "*",
                **trino.storage_properties(),
            },
        )
        self.sql(f"SET SESSION {name}.collect_extended_statistics_on_write = false")

    def session(self) -> str:
        # A second catalog, `race`, on the race proxy, for the concurrency probes. The container
        # reaches the runner's proxy through host.docker.internal (bench/trino.py).
        self.proxy = RaceProxy(bind="0.0.0.0").start()
        trino.start()
        self.conn = trino.connect()
        token = auth.onelake_token()
        self._catalog_ddl(CATALOG, ICEBERG_ENDPOINT, token)
        self._catalog_ddl(
            "race", self.proxy.endpoint.replace("127.0.0.1", "host.docker.internal"), token
        )
        self.version = f"{trino.version(self.conn)} ({trino.IMAGE})"
        listed = (self.ns,) in self.pyiceberg().list_namespaces()
        seen = self.sql(f"SHOW SCHEMAS FROM {CATALOG} LIKE '{self.ns}'")
        return (
            f"Trino {self.version}; {NAMESPACE} {'listed' if listed else 'NOT listed'}, "
            f"{'seen' if seen else 'NOT seen'} by Trino"
        )

    # -- create ------------------------------------------------------------------------------

    def create_table(self) -> str:
        table = self._create("base")
        self.can_create = True
        tbl = self.iceberg(table)
        ids = [f.field_id for f in tbl.schema().fields]
        location = tbl.metadata.location
        return (
            f"field ids {ids}, format-version {tbl.metadata.format_version}, "
            f"at the catalog's location `…{location[location.find('/Tables/') :]}`"
        )

    def create_if_not_exists(self) -> str:
        table = self._fresh("ine")
        self.sql(f"CREATE TABLE IF NOT EXISTS {self.t(table)} (id BIGINT, v BIGINT, extra BIGINT)")
        names = [f.name for f in self.iceberg(table).schema().fields]
        rows_ = self._py_rows(table)
        if "extra" in names or rows_ != SEED:
            raise NoOp(f"IF NOT EXISTS replaced the existing table: columns {names}, rows {rows_}")
        return f"accepted, the existing table untouched: columns {names}, rows {rows_}"

    def ctas(self) -> str:
        table = self.name("ctas")
        self.created.append(table)
        self.sql(f"CREATE TABLE {self.t(table)} AS {_select(SEED)}")
        return self._expect(table, SEED, "CTAS")

    def partitioned(self) -> str:
        table = self._partitioned("part")
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("partitioning returned success and the spec is empty")
        files = len(list(self.iceberg(table).scan().plan_files()))
        return f"spec {spec}; 3 rows over 2 partitions wrote {files} data file(s)"

    def _transform(self, kind: str) -> tuple[str, str, str]:
        columns, part, select = _transform_sql(kind)
        _, _, parts = transform_case(kind)
        try:
            table = self._create(f"tr_{kind}", columns, f"WITH (partitioning = ARRAY['{part}'])")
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
            self.sql(f"INSERT INTO {self.t(table)} SELECT BIGINT '1', {literal}")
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
        self.sql(f"ALTER TABLE {self.t(table)} SET PROPERTIES sorted_by = ARRAY['id']")
        if not self.iceberg(table).sort_order().fields:
            raise NoOp("SET PROPERTIES sorted_by returned success and the table has no sort order")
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
        return f"{self._expect(table, SEED[1:], 'DELETE')}; {self._delete_files(table)}"

    def update(self) -> str:
        table = self._fresh("update")
        self.sql(f"UPDATE {self.t(table)} SET v = 999 WHERE id = 1")
        return self._expect(table, [(1, 999), (2, 20), (3, 30)], "UPDATE")

    def merge_upsert(self) -> str:
        table = self._fresh("merge")
        self.sql(
            f"MERGE INTO {self.t(table)} t USING ({_select([(1, 777), (9, 90)])}) s "
            f"ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v "
            f"WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)"
        )
        return (
            self._expect(table, [(1, 777), (2, 20), (3, 30), (9, 90)], "MERGE, UPDATE + INSERT")
            + f"; {len(self._snapshots(table)) - 1} commit(s) after the seed; "
            + self._delete_files(table)
        )

    def truncate(self) -> str:
        table = self._fresh("truncate")
        self.sql(f"TRUNCATE TABLE {self.t(table)}")
        result = self._expect(table, [], "TRUNCATE")
        return f"{result}; {truncate_kind(self.iceberg(table))}"

    def insert_overwrite(self) -> str:
        """Trino has no INSERT OVERWRITE for an Iceberg table and no other statement that
        overwrites its data; asked anyway, so the no is in Trino's words."""
        table = self._fresh("overwrite")
        self.sql(f"INSERT OVERWRITE {self.t(table)} {_select(NEW_ROWS)}")
        return self._expect(table, NEW_ROWS, "INSERT OVERWRITE")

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
        table = self._create("promote", "id BIGINT, c INTEGER")
        self.sql(f"INSERT INTO {self.t(table)} VALUES (BIGINT '1', 7)")
        self.sql(f"ALTER TABLE {self.t(table)} ALTER COLUMN c SET DATA TYPE BIGINT")
        return promotion_check(self.iceberg(table))

    def partition_evolution(self) -> str:
        table = self._fresh("specevo")
        self.sql(
            f"ALTER TABLE {self.t(table)} SET PROPERTIES partitioning = ARRAY['bucket(id, 4)']"
        )
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("returned success and the table is still unpartitioned")
        return f"spec now {spec}"

    def write_after_evolution(self) -> str:
        """pyiceberg adds bucket(4, id), as for every engine; Trino writes before and after."""
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("evowrite")
        first = ", ".join(f"(BIGINT '{i}', BIGINT '{v}')" for i, v in EVOLVE_FIRST)
        then = ", ".join(f"(BIGINT '{i}', BIGINT '{v}')" for i, v in EVOLVE_THEN)
        self.sql(f"INSERT INTO {self.t(table)} VALUES {first}")
        evolve_spec(self.iceberg(table))
        self.sql(f"INSERT INTO {self.t(table)} VALUES {then}")
        count = self.sql(f"SELECT count(*) FROM {self.t(table)}")[0][0]
        return evolution_check(self.iceberg(table), count)

    def set_property(self) -> str:
        table = self._fresh("props")
        self.sql(
            f"ALTER TABLE {self.t(table)} SET PROPERTIES "
            f"extra_properties = MAP(ARRAY['probed-at'], ARRAY['{self.run}'])"
        )
        if self.iceberg(table).properties.get("probed-at") != self.run:
            raise NoOp("returned success and the property is not on the table")
        return "the property is on the table"

    # -- read --------------------------------------------------------------------------------

    def time_travel(self) -> str:
        table = self._fresh("travel")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        # The seed's snapshot, the one before the last INSERT: Trino's CREATE TABLE commits an
        # empty snapshot of its own first.
        seeded = self._snapshots(table)[-2].snapshot_id
        found = self.sql(f"SELECT count(*) FROM {self.t(table)} FOR VERSION AS OF {seeded}")
        if found[0][0] != 3:
            raise NoOp(f"FOR VERSION AS OF the seed's snapshot reads {found[0][0]} rows, not 3")
        return "FOR VERSION AS OF the seed's snapshot reads 3 rows (the table has 4)"

    def metadata_tables(self) -> str:
        table = self._fresh("inspect")
        found = self.sql(f"SELECT count(*) FROM {self.t(table + '$snapshots')}")
        return f'"t$snapshots" reads {found[0][0]} snapshot(s)'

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
        source = merge_source(OVERWRITE_DAY)
        self.sql(f"INSERT OVERWRITE {self.t(table)} {source}")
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
        lo, hi = (f"TIMESTAMP '{TS_FROM}'", f"TIMESTAMP '{TS_TO}'")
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
        """The branch as a write target. Trino documents no branch write; asked in Spark's form, so
        the no is in Trino's words."""
        return f'{self.t(table)}."branch_{BRANCH}"'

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
        self.sql(f"CREATE BRANCH probe_branch IN TABLE {self.t(table)}")
        refs = sorted(self.iceberg(table).metadata.refs)
        if "probe_branch" not in refs:
            raise NoOp(f"returned success and the refs are {refs}")
        return f"refs now {refs}"

    def create_tag(self) -> str:
        table = self._fresh("tag")
        # Trino has CREATE BRANCH and no tag statement: this is its branch syntax for a tag.
        self.sql(f"CREATE TAG probe_tag IN TABLE {self.t(table)}")
        refs = sorted(self.iceberg(table).metadata.refs)
        if "probe_tag" not in refs:
            raise NoOp(f"returned success and the refs are {refs}")
        return f"refs now {refs}"

    # -- maintenance -------------------------------------------------------------------------

    def _expire(self, table: str) -> None:
        """The engine's expiry, asked by expire_snapshots and expire_deletes_files."""
        self.sql(
            f"ALTER TABLE {self.t(table)} EXECUTE expire_snapshots(retention_threshold => '0s')"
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
        self.sql(f"ALTER TABLE {self.t(table)} EXECUTE optimize")
        after = len(list(self.iceberg(table).scan().plan_files()))
        if after >= before:
            raise NoOp(f"returned success and data files went {before} -> {after}")
        return self._expect(table, SEED + [(4, 40)], f"{before} -> {after} data file(s), data kept")

    def add_files(self) -> str:
        """Register a Parquet file no snapshot references (harness.stage_parquet)."""
        table = self._fresh("addfiles")
        folder = stage_parquet(self.iceberg(table))
        self.sql(
            f"ALTER TABLE {self.t(table)} EXECUTE add_files("
            f"location => '{folder}', format => 'PARQUET')"
        )
        return self._expect(table, sorted(SEED + ADD_FILES_ROWS), "add_files")

    def remove_orphan_files(self) -> str:
        """Delete a file no snapshot references (harness.stage_orphan); the rows stay."""
        table = self._fresh("orphans")
        path = stage_orphan(self.iceberg(table))
        self.sql(
            f"ALTER TABLE {self.t(table)} EXECUTE remove_orphan_files(retention_threshold => '0s')"
        )
        return self._expect(table, SEED, orphan_check(self.iceberg(table), path))

    def rewrite_manifests(self) -> str:
        table = self._fresh("manifests")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        before = len(self._snapshots(table))
        self.sql(f"ALTER TABLE {self.t(table)} EXECUTE optimize_manifests")
        if len(self._snapshots(table)) == before:
            raise NoOp("returned success and no new snapshot was committed")
        return "a new snapshot rewrote the manifests"

    # -- catalog -----------------------------------------------------------------------------

    def namespace_create(self) -> str:
        ns = self.name("ns")
        self.sql(f'CREATE SCHEMA {CATALOG}."{ns}"')
        self.namespaces.append(ns)
        if (ns,) not in self.pyiceberg().list_namespaces():
            raise NoOp("CREATE SCHEMA returned success and pyiceberg does not list it")
        return f"`{ns}` created; pyiceberg lists it"

    def namespace_drop(self) -> str:
        if not self.namespaces:
            raise Skip("no namespace was created to drop")
        ns = self.namespaces[-1]
        self.sql(f'DROP SCHEMA {CATALOG}."{ns}"')
        if (ns,) in self.pyiceberg().list_namespaces():
            raise NoOp("DROP SCHEMA returned success and pyiceberg still lists it")
        self.namespaces.remove(ns)
        return "the empty namespace is gone"

    def namespace_existing(self) -> str:
        self.sql(f'CREATE SCHEMA IF NOT EXISTS {CATALOG}."{self.ns}"')
        return f"accepted on the existing `{self.ns}`"

    def list_tables(self) -> str:
        """The engine's own listing of the probe namespace, against pyiceberg's."""
        statement = f'SHOW TABLES FROM {CATALOG}."{self.ns}"'
        return tables_listed(self.pyiceberg(), self.ns, statement, lambda: self.sql(statement))

    def list_namespaces(self) -> str:
        statement = f"SHOW SCHEMAS FROM {CATALOG}"
        return namespaces_listed(self.ns, self.sql(statement), statement)

    def drop_purge(self) -> str:
        """Trino's DROP TABLE has no PURGE clause: it removes the table's files itself."""
        table = self._fresh("droppable")
        tbl = self.iceberg(table)
        data = [task.file.file_path for task in tbl.scan().plan_files()]
        self.sql(f"DROP TABLE {self.t(table)}")
        if self.pyiceberg().table_exists((self.ns, table)):
            raise NoOp("returned success and the catalog still has it")
        self.created.remove(table)
        try:
            left = sum(1 for path in data if tbl.io.new_input(path).exists())
        except Exception as exc:  # noqa: BLE001 - informational
            return f"gone from the catalog; could not check storage: {_one_line(exc, 200)}"
        if left:
            raise NoOp(f"gone from the catalog, and {left} of {len(data)} data file(s) remain")
        return f"gone from the catalog; 0 of {len(data)} data file(s) still in storage"

    # -- concurrency -------------------------------------------------------------------------

    def _race(self, key: str, statement: str) -> str:
        """pyiceberg makes and seeds the table; Trino writes through the `race` catalog, whose
        commit bench.capability.race holds until pyiceberg's has landed."""
        if self.conn is None:
            raise Skip("no Trino session")
        table = self.name(key)
        self.pyiceberg().create_table((self.ns, table), schema=iceberg_schema())
        self.created.append(table)
        self.iceberg(table).append(rows(SEED))
        raced = self.t(table, catalog="race")
        return race_probe(
            key, self.pyiceberg(), self.proxy, table, lambda: self.sql(statement.format(t=raced))
        )

    def race_append(self) -> str:
        return self._race("race_append", "INSERT INTO {t} " + _select([(5, 50)]))

    def race_delete(self) -> str:
        return self._race("race_delete", "DELETE FROM {t} WHERE id = 1")

    def race_update(self) -> str:
        return self._race("race_update", "UPDATE {t} SET v = v + 1 WHERE id = 2")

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
    ("session", "Trino starts and attaches the REST catalog", "session"),
    ("create", "CREATE TABLE (the catalog assigns the location)", "create_table"),
    ("create", "CREATE TABLE IF NOT EXISTS on an existing table", "create_if_not_exists"),
    ("create", "CREATE TABLE ... AS SELECT", "ctas"),
    ("create", "WITH (partitioning = ARRAY['p']), then INSERT", "partitioned"),
    ("create", "SET PROPERTIES sorted_by (sort order)", "sort_order"),
    ("create", "partitioning bucket(id, 4), then INSERT", "partition_bucket"),
    ("create", "partitioning truncate(x, 2), then INSERT", "partition_truncate"),
    ("create", "partitioning year / month / day / hour, then INSERT", "partition_temporal"),
    ("create", "types: decimal, date, timestamp, timestamptz, uuid, binary", "types_scalar"),
    ("create", "nested types: struct, list, map", "types_nested"),
    ("write", "INSERT INTO", "insert_into"),
    ("write", "INSERT INTO ... SELECT", "insert_select"),
    ("write", "DELETE FROM", "delete_from"),
    ("write", "UPDATE", "update"),
    ("write", "MERGE, two actions: MATCHED UPDATE + NOT MATCHED INSERT", "merge_upsert"),
    ("write", "TRUNCATE TABLE", "truncate"),
    ("write", "INSERT OVERWRITE (no such statement)", "insert_overwrite"),
    ("write", "CREATE OR REPLACE TABLE ... AS", "create_or_replace"),
    ("schema", "ALTER TABLE ADD COLUMN", "add_column"),
    ("schema", "ALTER TABLE DROP COLUMN", "drop_column"),
    ("schema", "ALTER TABLE RENAME COLUMN", "rename_column"),
    ("schema", "ALTER COLUMN c SET DATA TYPE BIGINT (int -> long)", "type_promotion"),
    ("schema", "SET PROPERTIES partitioning (partition evolution)", "partition_evolution"),
    ("schema", "INSERT, pyiceberg adds bucket(4, id), INSERT", "write_after_evolution"),
    ("schema", "SET PROPERTIES extra_properties", "set_property"),
    ("read", "time travel, FOR VERSION AS OF", "time_travel"),
    ("read", 'metadata tables ("t$snapshots")', "metadata_tables"),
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
    ("refs", "CREATE BRANCH ... IN TABLE", "create_branch"),
    ("refs", "CREATE TAG ... IN TABLE", "create_tag"),
    ("refs", "INSERT INTO a branch", "branch_insert"),
    ("refs", "DELETE on a branch", "branch_delete"),
    ("refs", "MERGE into a branch", "branch_merge"),
    ("maintenance", "EXECUTE expire_snapshots", "expire_snapshots"),
    ("maintenance", "EXECUTE expire_snapshots: freed files deleted", "expire_deletes_files"),
    ("maintenance", "EXECUTE optimize (compaction)", "rewrite_data_files"),
    ("maintenance", "EXECUTE optimize_manifests", "rewrite_manifests"),
    ("maintenance", "EXECUTE add_files", "add_files"),
    ("maintenance", "EXECUTE remove_orphan_files", "remove_orphan_files"),
    ("catalog", "CREATE SCHEMA (namespace)", "namespace_create"),
    ("catalog", "DROP SCHEMA (namespace)", "namespace_drop"),
    ("catalog", "CREATE SCHEMA IF NOT EXISTS, existing namespace", "namespace_existing"),
    ("catalog", "list tables of a namespace in SQL", "list_tables"),
    ("catalog", "list the catalog's namespaces in SQL", "list_namespaces"),
    ("catalog", "DROP TABLE, its files removed", "drop_purge"),
    ("concurrency", "INSERT INTO; B appends between Trino's read and commit", "race_append"),
    ("concurrency", "DELETE id 1; B appends", "race_delete"),
    ("concurrency", "UPDATE v = v + 1 on id 2; B appends", "race_update"),
]


def write_step_summary(probe: TrinoCapability) -> None:
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if not target:
        return
    counts = probe.report.tally()
    lines = [
        "## OneLake Iceberg REST catalog, asked by Trino",
        "",
        f"{counts[SUPPORTED]} supported · {counts[REFUSED]} refused · "
        f"{counts[NOOP]} accepted then ignored · "
        f"{counts[SKIPPED]} skipped · {counts[BROKEN]} could not be asked",
        "",
        *probe.report.markdown(),
        "",
        f"Trino `{probe.version}` · namespace `{probe.ns}` · run `{probe.run}`",
    ]
    with open(target, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main() -> int:
    if not any_wanted(PROBES):
        print(f"this run asks none of {', '.join(sorted(asked()))} of this client")
        return 0
    _patch_pyiceberg()
    cfg = Config.from_env()
    probe = TrinoCapability(cfg)
    print(f"workspace {cfg.workspace_id}  lakehouse {cfg.lakehouse_id}  namespace {NAMESPACE}")

    try:
        for group, question, method in PROBES:
            if not wanted(method):
                continue
            ok = probe.report.run(group, question, getattr(probe, method))
            if not ok and method == "session":
                print("\nstopped: no Trino session, so nothing below could be asked")
                write_step_summary(probe)
                return 1
    finally:
        try:
            probe.drop_everything()
        except Exception as exc:  # noqa: BLE001 - teardown must not mask the findings
            print(f"  warning: teardown failed: {_one_line(exc, 200)}")
        if probe.conn is not None:
            probe.conn.close()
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
    probe.report.save("trino", probe.version)
    return 0


if __name__ == "__main__":
    sys.exit(main())
