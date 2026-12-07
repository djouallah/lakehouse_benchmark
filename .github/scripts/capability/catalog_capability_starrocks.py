"""What the OneLake Iceberg REST catalog lets StarRocks do.

StarRocks' Iceberg tables are the Iceberg Java library in its front end (fe/fe-core
connector/iceberg): the REST catalog, the commits and every ALTER go through it. The back end, C++,
reads and writes the Parquet files. Every statement is StarRocks' own SQL
(docs/en/data_source/catalog/iceberg, branch-4.1).

THE SERVER IS bench.starrocks': the allin1 image, the catalog on the bearer, the files through
hadoop-azure's WorkloadIdentityTokenProvider. OneLake wants each table's location, so every CREATE
passes one, as the ETL does. A second catalog, `race`, points at the race proxy for the concurrency
probes; the container reaches the runner's proxy through host.docker.internal. StarRocks caches
table metadata (bench.starrocks says for how long), so a probe that changes a table through
pyiceberg and then writes through StarRocks asks what StarRocks does with the table it holds.

StarRocks has no time-zone-aware timestamp and no UUID column type: DATETIME creates an Iceberg
`timestamp`, VARCHAR a `string`. Their values read back as the expected text, so the type probe
also checks the Iceberg type the column got.

EVERY PROBE CHECKS ITS EFFECT through pyiceberg, which reads what the CATALOG now says rather
than what StarRocks cached. Accepted with no effect is a no-op, not a yes. Every error StarRocks
raises is a `no` carrying its full message, so the log says whose limit it is.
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
    aged_cutoff,
    aged_orphan,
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
from isolation_duckdb import race_probe

from bench import auth, scrub, starrocks
from bench.capability.race import RaceProxy
from bench.config import Config

CATALOG = starrocks.CATALOG
# What INSERT OVERWRITE and CREATE OR REPLACE TABLE ... AS leave in the table.
NEW_ROWS = [(7, 70), (8, 80)]
SEED = [(1, 10), (2, 20), (3, 30)]


def _one_line(text: object, limit: int = 700) -> str:
    flat = " ".join(scrub.scrub(text).split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


def _say(text: object) -> None:
    print(scrub.scrub(text), flush=True)


# Column type and literal for each TYPE_EXPECTED case, in StarRocks' spelling, and the Iceberg type
# the column must get. timestamptz and uuid have no StarRocks type: the nearest one is asked.
TYPES = {
    "decimal": ("DECIMAL(10, 2)", "CAST('12.34' AS DECIMAL(10, 2))", "decimal(10, 2)"),
    "date": ("DATE", "CAST('2026-01-02' AS DATE)", "date"),
    "timestamp": ("DATETIME", "CAST('2026-01-02 03:04:05.123456' AS DATETIME)", "timestamp"),
    "timestamptz": ("DATETIME", "CAST('2026-01-02 03:04:05.123456' AS DATETIME)", "timestamptz"),
    "uuid": ("VARCHAR(36)", "'6f1c2d3e-4b5a-4c6d-8e7f-0123456789ab'", "uuid"),
    "binary": ("VARBINARY", "to_binary('0102', 'hex')", "binary"),
    "struct": (
        "STRUCT<a BIGINT, b STRING>",
        "named_struct('a', CAST(1 AS BIGINT), 'b', 'x')",
        "struct",
    ),
    "list": ("ARRAY<BIGINT>", "CAST([1, 2, 3] AS ARRAY<BIGINT>)", "list"),
    "map": ("MAP<STRING, BIGINT>", "map('k', CAST(1 AS BIGINT))", "map"),
}


def _union(rows_: list[str]) -> str:
    return " UNION ALL ".join(f"SELECT {r}" for r in rows_)


def _select(pairs) -> str:
    """A SELECT yielding BIGINT (id, v) rows, so no insert depends on implicit casts."""
    return _union([f"CAST({i} AS BIGINT) AS id, CAST({v} AS BIGINT) AS v" for i, v in pairs])


def _transform_sql(kind: str) -> tuple[str, str, str]:
    """(columns, PARTITION BY expression, INSERT's SELECT) for one transform_case. StarRocks
    writes the column first: bucket(id, 4), truncate(x, 2)."""
    if kind == "bucket":
        columns, part = "id BIGINT, x BIGINT", "bucket(id, 4)"
        pairs = TRANSFORM_ROWS["bucket"]
        select = _union([f"CAST({i} AS BIGINT), CAST({v} AS BIGINT)" for i, v in pairs])
    elif kind == "truncate":
        columns, part = "id BIGINT, x STRING", "truncate(x, 2)"
        select = _union([f"CAST({i} AS BIGINT), '{v}'" for i, v in TRANSFORM_ROWS["truncate"]])
    else:
        columns, part = "id BIGINT, x DATETIME", f"{kind}(x)"
        pairs = TRANSFORM_ROWS["temporal"]
        select = _union([f"CAST({i} AS BIGINT), CAST('{v}' AS DATETIME)" for i, v in pairs])
    return columns, part, select


def _union_days(triples) -> str:
    return " UNION ALL ".join(
        f"SELECT CAST({i} AS BIGINT) AS id, CAST({v} AS BIGINT) AS v, CAST('{d}' AS DATE) AS d"
        for i, v, d in triples
    )


class StarRocksCapability:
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
        """One statement. StarRocks' own `no` becomes `Refused`, with its code and message."""
        _say(f"       > {_one_line(statement, 300)}")
        try:
            with self.conn.cursor() as cur:
                cur.execute(statement)
                return [tuple(row) for row in cur.fetchall()]
        except Exception as exc:  # noqa: BLE001 - every StarRocks error is an answer
            raise Refused(_one_line(f"{type(exc).__name__}: {exc}")) from None

    def name(self, what: str) -> str:
        return f"sr_{self.run}_{what}"

    def t(self, table: str, ns: str | None = None, catalog: str = CATALOG) -> str:
        return f"`{catalog}`.`{ns or self.ns}`.`{table}`"

    def location(self, table: str) -> str:
        return f'PROPERTIES ("location" = "{self.cfg.base_path}/Tables/{self.ns}/{table}")'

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

    def _own_rows(self, table: str, cols: str = "id, v"):
        try:
            with self.conn.cursor() as cur:
                cur.execute(f"SELECT {cols} FROM {self.t(table)} ORDER BY id")
                return [tuple(r) for r in cur.fetchall()]
        except Exception as exc:  # noqa: BLE001 - a read-back must not decide the answer
            return f"StarRocks could not read it back: {_one_line(exc, 300)}"

    def _expect(self, table: str, expected: list[tuple], what: str, cols=("id", "v")) -> str:
        """pyiceberg decides, because it reads the catalog; StarRocks' own read is reported."""
        py = self._py_rows(table, cols)
        own = self._own_rows(table, ", ".join(cols))
        if py != expected:
            raise NoOp(
                f"{what} returned success; expected {expected}, pyiceberg reads {py}, "
                f"StarRocks reads {own}"
            )
        agree = "StarRocks agrees" if own == py else f"StarRocks reads {own}"
        return f"{what}: pyiceberg reads {py}; {agree}"

    def _delete_files(self, table: str) -> str:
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
        """`tail` is what goes between the columns and PROPERTIES: PARTITION BY, ORDER BY."""
        table = self.name(what)
        self.sql(f"CREATE TABLE {self.t(table)} ({columns}) {tail} {self.location(table)}")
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

    # -- session -----------------------------------------------------------------------------

    def session(self) -> str:
        self.proxy = RaceProxy(bind="0.0.0.0").start()
        starrocks.start()
        self.conn = starrocks.connect()
        token = auth.onelake_token()
        starrocks.attach(self.conn, self.cfg, token)
        try:
            starrocks.attach(
                self.conn,
                self.cfg,
                token,
                name="race",
                uri=self.proxy.endpoint.replace("127.0.0.1", "host.docker.internal"),
                use=False,
            )
            race = "race catalog attached"
        except Exception as exc:  # noqa: BLE001 - the race probes say so on their own
            race = f"race catalog refused: {_one_line(exc, 300)}"
        self.version = f"{starrocks.version(self.conn)} ({starrocks.IMAGE})"
        listed = (self.ns,) in self.pyiceberg().list_namespaces()
        seen = self.sql(f"SHOW DATABASES FROM `{CATALOG}` LIKE '{self.ns}'")
        return (
            f"StarRocks {self.version}; {NAMESPACE} {'listed' if listed else 'NOT listed'}, "
            f"{'seen' if seen else 'NOT seen'} by StarRocks; {race}"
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
            f"at `…{location[location.find('/Tables/') :]}`"
        )

    def create_if_not_exists(self) -> str:
        table = self._fresh("ine")
        self.sql(
            f"CREATE TABLE IF NOT EXISTS {self.t(table)} (id BIGINT, v BIGINT, extra BIGINT) "
            f"{self.location(table)}"
        )
        names = [f.name for f in self.iceberg(table).schema().fields]
        rows_ = self._py_rows(table)
        if "extra" in names or rows_ != SEED:
            raise NoOp(f"IF NOT EXISTS replaced the existing table: columns {names}, rows {rows_}")
        return f"accepted, the existing table untouched: columns {names}, rows {rows_}"

    def ctas(self) -> str:
        table = self.name("ctas")
        self.created.append(table)
        self.sql(f"CREATE TABLE {self.t(table)} {self.location(table)} AS {_select(SEED)}")
        return self._expect(table, SEED, "CTAS")

    def partitioned(self) -> str:
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("part", "id BIGINT, v BIGINT, p STRING", "PARTITION BY (p)")
        self.sql(
            f"INSERT INTO {self.t(table)} "
            + _union(
                [
                    "CAST(1 AS BIGINT), CAST(10 AS BIGINT), 'a'",
                    "CAST(2 AS BIGINT), CAST(20 AS BIGINT), 'a'",
                    "CAST(3 AS BIGINT), CAST(30 AS BIGINT), 'b'",
                ]
            )
        )
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("PARTITION BY returned success and the spec is empty")
        files = len(list(self.iceberg(table).scan().plan_files()))
        return f"spec {spec}; 3 rows over 2 partitions wrote {files} data file(s)"

    def _transform(self, kind: str) -> tuple[str, str, str]:
        columns, part, select = _transform_sql(kind)
        _, _, parts = transform_case(kind)
        try:
            table = self._create(f"tr_{kind}", columns, f"PARTITION BY ({part})")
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
        column, literal, iceberg_type = TYPES[name]
        try:
            table = self._create(f"type_{name}", f"id BIGINT, x {column}")
            self.sql(f"INSERT INTO {self.t(table)} SELECT CAST(1 AS BIGINT), {literal}")
        except Refused as exc:
            return name, REFUSED, str(exc)
        tbl = self.iceberg(table)
        got = str(tbl.schema().find_field("x").field_type)
        if not got.startswith(iceberg_type):
            return name, REFUSED, f"no {name} column type: {column} makes an Iceberg `{got}`"
        return type_result(tbl, name)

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
        self.sql(f"ALTER TABLE {self.t(table)} ORDER BY (id)")
        if not self.iceberg(table).sort_order().fields:
            raise NoOp("ORDER BY returned success and the table has no sort order")
        return "sort order set"

    def sort_order_at_create(self) -> str:
        """Not a grid row: a sort order StarRocks sets when it creates the table (4.0+)."""
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("sortedcreate", tail="ORDER BY (id)")
        order = self.iceberg(table).sort_order()
        if not order.fields:
            raise NoOp("CREATE TABLE ... ORDER BY returned success and the table has no sort order")
        return f"sort order {[str(f) for f in order.fields]}"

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
            f"MERGE INTO {self.t(table)} AS t USING ({_select([(1, 777), (9, 90)])}) AS s "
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
        """StarRocks' whole-table overwrite is INSERT OVERWRITE; an append instead is a no-op."""
        table = self._fresh("overwrite")
        uuid = self.iceberg(table).metadata.table_uuid
        before = len(self._snapshots(table))
        self.sql(f"INSERT OVERWRITE {self.t(table)} {_select([(7, 70), (8, 80)])}")
        snapshots = self._snapshots(table)
        summary = snapshots[-1].summary
        operation = summary.operation.value if summary is not None else "?"
        result = self._expect(table, [(7, 70), (8, 80)], "INSERT OVERWRITE")
        result = same_table(self.iceberg(table), uuid, result)
        return f"{result}, {len(snapshots) - before} snapshot(s) added, operation {operation}"

    def create_or_replace(self) -> str:
        """CREATE OR REPLACE TABLE ... AS over an existing table: the same table (its uuid kept),
        holding only the new rows. A drop and a fresh create is not a replace."""
        table = self._fresh("replace")
        uuid = self.iceberg(table).metadata.table_uuid
        self.sql(
            f"CREATE OR REPLACE TABLE {self.t(table)} {self.location(table)} AS {_select(NEW_ROWS)}"
        )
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
        self.sql(f"INSERT INTO {self.t(table)} SELECT CAST(1 AS BIGINT), CAST(7 AS INT)")
        self.sql(f"ALTER TABLE {self.t(table)} MODIFY COLUMN c BIGINT")
        return promotion_check(self.iceberg(table))

    def partition_evolution(self) -> str:
        table = self._fresh("specevo")
        self.sql(f"ALTER TABLE {self.t(table)} ADD PARTITION COLUMN id")
        spec = [str(f.transform) for f in self.iceberg(table).spec().fields]
        if not spec:
            raise NoOp("returned success and the table is still unpartitioned")
        return f"spec now {spec}"

    def write_after_evolution(self) -> str:
        """pyiceberg adds bucket(4, id), as for every engine; StarRocks writes before and after."""
        if not self.can_create:
            raise Skip("no table could be created")
        table = self._create("evowrite")
        self.sql(f"INSERT INTO {self.t(table)} {_select(EVOLVE_FIRST)}")
        evolve_spec(self.iceberg(table))
        self.sql(f"INSERT INTO {self.t(table)} {_select(EVOLVE_THEN)}")
        count = self.sql(f"SELECT count(*) FROM {self.t(table)}")[0][0]
        return evolution_check(self.iceberg(table), count)

    def set_property(self) -> str:
        table = self._fresh("props")
        self.sql(f'ALTER TABLE {self.t(table)} SET ("probed_at" = "{self.run}")')
        if self.iceberg(table).properties.get("probed_at") != self.run:
            raise NoOp("returned success and the property is not on the table")
        return "the property is on the table"

    # -- read --------------------------------------------------------------------------------

    def time_travel(self) -> str:
        table = self._fresh("travel")
        seeded = self._snapshots(table)[-1].snapshot_id
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        found = self.sql(f"SELECT count(*) FROM {self.t(table)} FOR VERSION AS OF {seeded}")
        if found[0][0] != 3:
            raise NoOp(f"FOR VERSION AS OF the seed's snapshot reads {found[0][0]} rows, not 3")
        return "FOR VERSION AS OF the seed's snapshot reads 3 rows (the table has 4)"

    def metadata_tables(self) -> str:
        table = self._fresh("inspect")
        found = self.sql(f"SELECT count(*) FROM `{CATALOG}`.`{self.ns}`.`{table}$snapshots`")
        return f"table$snapshots reads {found[0][0]} snapshot(s)"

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
                    f"MERGE INTO {self.t(table)} AS t USING ({merge_source(pairs)}) AS s "
                    f"ON t.id = s.id AND t.d = s.d{scope} WHEN MATCHED THEN UPDATE SET v = s.v "
                    "WHEN NOT MATCHED THEN INSERT (id, v, d) VALUES (s.id, s.v, s.d)"
                )
            return (
                f"MERGE INTO {self.t(table)} AS t USING ({_select(pairs)}) AS s "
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
                f"MERGE INTO {self.t(table)} AS t USING ({_select(pairs)}) AS s "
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
        replaced. StarRocks' dynamic_overwrite session variable."""
        table = self._stats_table("povw", True)
        source = _union_days(OVERWRITE_DAY)
        self.sql("SET dynamic_overwrite = true")
        try:
            self.sql(f"INSERT OVERWRITE {self.t(table)} {source}")
        finally:
            self.sql("SET dynamic_overwrite = false")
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
        lo, hi = (f"CAST('{TS_FROM}' AS DATETIME)", f"CAST('{TS_TO}' AS DATETIME)")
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
        """The branch as a write target. StarRocks' `FOR VERSION AS OF <branch>` target (INSERT in
        4.1; DELETE and MERGE on main, #81554)."""
        return f"{self.t(table)} FOR VERSION AS OF {BRANCH}"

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
            f"MERGE INTO {self._branch(table)} AS t USING ({_select(BRANCH_MERGE)}) AS s "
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
        self.sql(
            f"ALTER TABLE {self.t(table)} EXECUTE expire_snapshots("
            "older_than = '2099-01-01 00:00:00', retain_last = 1)"
        )

    def expire_snapshots(self) -> str:
        """Every snapshot is older than 2099; Iceberg keeps the current one regardless."""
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
        # A named argument is a bare identifier (StarRocks.g4 `namedArgument`). The docs quote the
        # key, which parses as a positional comparison bound to rewrite_all (runs 41602439955 and
        # 41604119887).
        self.sql(f"ALTER TABLE {self.t(table)} EXECUTE rewrite_data_files(rewrite_all = true)")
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
            f"location = '{folder}', file_format = 'parquet')"
        )
        return self._expect(table, sorted(SEED + ADD_FILES_ROWS), "add_files")

    def remove_orphan_files(self) -> str:
        """Delete a file no snapshot references; the rows stay. StarRocks refuses an
        `older_than` under its minimum retention, 86400 s, so the file is one an earlier run
        staged (harness.aged_orphan), and the cutoff is in StarRocks' own clock and zone."""
        table, path, age = aged_orphan(self.pyiceberg(), self.ns, "starrocks", SEED)
        cutoff = aged_cutoff(self.sql("SELECT now()")[0][0], age)
        try:
            self.sql(
                f"ALTER TABLE {self.t(table)} EXECUTE remove_orphan_files(older_than = '{cutoff}')"
            )
            gone = orphan_check(self.iceberg(table), path)
            return self._expect(table, SEED, f"{gone} ({age / 3600:.0f} h old)")
        finally:
            restage_aged(self.pyiceberg(), self.ns, table)

    def rewrite_manifests(self) -> str:
        table = self._fresh("manifests")
        self.sql(f"INSERT INTO {self.t(table)} {_select([(4, 40)])}")
        before = len(self._snapshots(table))
        self.sql(f"ALTER TABLE {self.t(table)} EXECUTE rewrite_manifests()")
        if len(self._snapshots(table)) == before:
            raise NoOp("returned success and no new snapshot was committed")
        return "a new snapshot rewrote the manifests"

    # -- catalog -----------------------------------------------------------------------------

    def namespace_create(self) -> str:
        ns = self.name("ns")
        self.sql(f"CREATE DATABASE `{CATALOG}`.`{ns}`")
        self.namespaces.append(ns)
        if (ns,) not in self.pyiceberg().list_namespaces():
            raise NoOp("CREATE DATABASE returned success and pyiceberg does not list it")
        return f"`{ns}` created; pyiceberg lists it"

    def namespace_drop(self) -> str:
        if not self.namespaces:
            raise Skip("no namespace was created to drop")
        ns = self.namespaces[-1]
        self.sql(f"DROP DATABASE `{CATALOG}`.`{ns}`")
        if (ns,) in self.pyiceberg().list_namespaces():
            raise NoOp("DROP DATABASE returned success and pyiceberg still lists it")
        self.namespaces.remove(ns)
        return "the empty namespace is gone"

    def namespace_existing(self) -> str:
        self.sql(f"CREATE DATABASE IF NOT EXISTS `{CATALOG}`.`{self.ns}`")
        return f"accepted on the existing `{self.ns}`"

    def list_tables(self) -> str:
        """The engine's own listing of the probe namespace, against pyiceberg's."""
        statement = f"SHOW TABLES FROM `{CATALOG}`.`{self.ns}`"
        return tables_listed(self.pyiceberg(), self.ns, statement, lambda: self.sql(statement))

    def list_namespaces(self) -> str:
        statement = f"SHOW DATABASES FROM `{CATALOG}`"
        return namespaces_listed(self.ns, self.sql(statement), statement)

    def drop_purge(self) -> str:
        """StarRocks' purge is DROP TABLE ... FORCE; then whether the files are gone."""
        table = self._fresh("droppable")
        tbl = self.iceberg(table)
        data = [task.file.file_path for task in tbl.scan().plan_files()]
        self.sql(f"DROP TABLE {self.t(table)} FORCE")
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
        """pyiceberg makes and seeds the table; StarRocks writes through the `race` catalog, whose
        commit bench.capability.race holds until pyiceberg's has landed."""
        if self.conn is None:
            raise Skip("no StarRocks session")
        table = self.name(key)
        self.pyiceberg().create_table((self.ns, table), schema=iceberg_schema())
        self.created.append(table)
        self.iceberg(table).append(rows(SEED))
        raced = self.t(table, catalog="race")
        write = lambda: self.sql(statement.format(t=raced))  # noqa: E731
        try:
            return race_probe(key, self.pyiceberg(), self.proxy, table, write)
        except Exception as exc:  # noqa: BLE001 - re-raised unless it is StarRocks' own no
            # No commit was tried because the statement itself is refused on Iceberg tables:
            # that is the engine's `no`, not a probe that could not ask.
            if "commits [none]" in str(exc) and "does not support" in str(exc):
                raise Refused(str(exc)) from None
            raise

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
    ("session", "StarRocks starts and attaches the REST catalog", "session"),
    ("create", "CREATE TABLE ... PROPERTIES (location)", "create_table"),
    ("create", "CREATE TABLE IF NOT EXISTS on an existing table", "create_if_not_exists"),
    ("create", "CREATE TABLE ... AS SELECT", "ctas"),
    ("create", "PARTITION BY (p), then INSERT", "partitioned"),
    ("create", "ALTER TABLE ORDER BY (sort order)", "sort_order"),
    ("create", "CREATE TABLE ... ORDER BY (sort order at create)", "sort_order_at_create"),
    ("create", "PARTITION BY (bucket(id, 4)), then INSERT", "partition_bucket"),
    ("create", "PARTITION BY (truncate(x, 2)), then INSERT", "partition_truncate"),
    ("create", "PARTITION BY year / month / day / hour, then INSERT", "partition_temporal"),
    ("create", "types: decimal, date, timestamp, timestamptz, uuid, binary", "types_scalar"),
    ("create", "nested types: struct, list, map", "types_nested"),
    ("write", "INSERT INTO", "insert_into"),
    ("write", "INSERT INTO ... SELECT", "insert_select"),
    ("write", "DELETE FROM", "delete_from"),
    ("write", "UPDATE", "update"),
    ("write", "MERGE, two actions: MATCHED UPDATE + NOT MATCHED INSERT", "merge_upsert"),
    ("write", "TRUNCATE TABLE", "truncate"),
    ("write", "INSERT OVERWRITE (whole-table overwrite)", "insert_overwrite"),
    ("write", "CREATE OR REPLACE TABLE ... AS", "create_or_replace"),
    ("schema", "ALTER TABLE ADD COLUMN", "add_column"),
    ("schema", "ALTER TABLE DROP COLUMN", "drop_column"),
    ("schema", "ALTER TABLE RENAME COLUMN", "rename_column"),
    ("schema", "ALTER TABLE MODIFY COLUMN c BIGINT (int -> long)", "type_promotion"),
    ("schema", "ALTER TABLE ADD PARTITION COLUMN (partition evolution)", "partition_evolution"),
    ("schema", "INSERT, pyiceberg adds bucket(4, id), INSERT", "write_after_evolution"),
    ("schema", 'ALTER TABLE SET ("key" = "value")', "set_property"),
    ("read", "time travel, FOR VERSION AS OF", "time_travel"),
    ("read", "metadata tables (table$snapshots)", "metadata_tables"),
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
    ("refs", "ALTER TABLE CREATE BRANCH", "create_branch"),
    ("refs", "ALTER TABLE CREATE TAG", "create_tag"),
    ("refs", "INSERT INTO a branch", "branch_insert"),
    ("refs", "DELETE on a branch", "branch_delete"),
    ("refs", "MERGE into a branch", "branch_merge"),
    ("maintenance", "EXECUTE expire_snapshots", "expire_snapshots"),
    ("maintenance", "EXECUTE expire_snapshots: freed files deleted", "expire_deletes_files"),
    ("maintenance", "EXECUTE rewrite_data_files (compaction)", "rewrite_data_files"),
    ("maintenance", "EXECUTE rewrite_manifests", "rewrite_manifests"),
    ("maintenance", "EXECUTE add_files", "add_files"),
    ("maintenance", "EXECUTE remove_orphan_files", "remove_orphan_files"),
    ("catalog", "CREATE DATABASE (namespace)", "namespace_create"),
    ("catalog", "DROP DATABASE (namespace)", "namespace_drop"),
    ("catalog", "CREATE DATABASE IF NOT EXISTS, existing namespace", "namespace_existing"),
    ("catalog", "list tables of a namespace in SQL", "list_tables"),
    ("catalog", "list the catalog's namespaces in SQL", "list_namespaces"),
    ("catalog", "DROP TABLE ... FORCE, its files removed", "drop_purge"),
    ("concurrency", "INSERT INTO; B appends between StarRocks' read and commit", "race_append"),
    ("concurrency", "DELETE id 1; B appends", "race_delete"),
    ("concurrency", "UPDATE v = v + 1 on id 2; B appends", "race_update"),
]


def write_step_summary(probe: StarRocksCapability) -> None:
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if not target:
        return
    counts = probe.report.tally()
    lines = [
        "## OneLake Iceberg REST catalog, asked by StarRocks",
        "",
        f"{counts[SUPPORTED]} supported · {counts[REFUSED]} refused · "
        f"{counts[NOOP]} accepted then ignored · "
        f"{counts[SKIPPED]} skipped · {counts[BROKEN]} could not be asked",
        "",
        *probe.report.markdown(),
        "",
        f"StarRocks `{probe.version}` · namespace `{probe.ns}` · run `{probe.run}`",
    ]
    with open(target, "a", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")


def main() -> int:
    if not any_wanted(PROBES):
        print(f"this run asks none of {', '.join(sorted(asked()))} of this client")
        return 0
    cfg = Config.from_env()
    probe = StarRocksCapability(cfg)
    print(f"workspace {cfg.workspace_id}  lakehouse {cfg.lakehouse_id}  namespace {NAMESPACE}")

    try:
        for group, question, method in PROBES:
            if not wanted(method):
                continue
            ok = probe.report.run(group, question, getattr(probe, method))
            if not ok and method == "session":
                print("\nstopped: no StarRocks session, so nothing below could be asked")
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
    probe.report.save("starrocks", probe.version)
    return 0


if __name__ == "__main__":
    sys.exit(main())
