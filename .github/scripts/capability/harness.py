"""What every capability probe shares: the outcomes, the report, and the fixtures and checks.

Each engine's probe script asks one engine what it can do against the OneLake Iceberg REST catalog
and checks the effect through pyiceberg, which reads what the CATALOG now says rather than what
the engine cached. A probe returns a detail string for `supported`, or raises `Refused`, `NoOp`,
`Skip` or `Broken`; anything else is classified by the status code in its message.

Every reading lands in results/capability/<client>.json (save_results), which render_readme.py
turns into the site's docs/data/capability.json.
"""

from __future__ import annotations

import json
import os
from datetime import UTC

from bench import scrub

NAMESPACE = "_bench_capability"

# Probe outcomes. Three of them are answers about the endpoint:
#
#   supported  the request was taken and had the effect it describes
#   no         the endpoint declined it, with a status code and a message
#   no-op      the request was accepted and the effect was not applied
#
# A no-op is tracked apart from a `no` because the response does not distinguish the two: both
# come back without an error in the client's hands, so only a probe that CHECKS THE EFFECT can
# tell them apart. That is why create_staged asks whether the table is there. `broken` is the
# only outcome that says nothing about the endpoint, because the probe could not ask its question.
SUPPORTED, REFUSED, NOOP, SKIPPED, BROKEN = (
    "supported",
    "no",
    "no-op",
    "skipped",
    "broken",
)

MARK = {SUPPORTED: "yes", REFUSED: "no", NOOP: "no-op", SKIPPED: "—", BROKEN: "?"}


class Skip(Exception):
    """A probe with nothing to ask this run, because a prerequisite did not land."""


class Refused(Exception):
    """The endpoint answered, and the answer was no. A finding, not a failure."""


class NoOp(Exception):
    """The endpoint took the request, returned success, and did not do it."""


class Broken(Exception):
    """The probe could not ask its question, whatever the message says."""


# --------------------------------------------------------------------------------------------
# the probe harness
# --------------------------------------------------------------------------------------------


def _is_server_refusal(message: str) -> bool:
    """Did the endpoint answer no, as opposed to the client or the network falling over?"""
    lowered = message.lower()
    marks = (
        "400",
        "403",
        "404",
        "405",
        "409",
        "415",
        "422",
        "501",
        "badrequest",
        "bad request",
        "not implemented",
        "unsupported",
        "malformed",
        "already exists",
        "notfound",
        "not found",
        "forbidden",
        "commitfailed",
        "does not support endpoint",
    )
    return any(mark in lowered for mark in marks)


def asked() -> set[str]:
    """The probe keys this run asks: $CAPABILITY_PROBES, comma-separated. Empty asks them all."""
    return {k.strip() for k in os.environ.get("CAPABILITY_PROBES", "").split(",") if k.strip()}


# Normally asked: the session, and CREATE TABLE, which tells the probes that need a table
# whether the engine can make one.
ALWAYS = ("session", "create_table")


def wanted(method: str) -> bool:
    """Geography reads use a separate fixture, not the generic create_table probe."""
    keys = asked()
    if keys == {"read_geography"}:
        return method in ("session", "read_geography")
    return not keys or method in keys or method in ALWAYS


def any_wanted(probes) -> bool:
    """Does this run ask this client anything beyond the ALWAYS probes?"""
    return any(wanted(method) for _, _, method in probes if method not in ALWAYS)


def geography_probes(probes):
    if asked() == {"read_geography"}:
        return [*probes, ("setup", "OneLake v3 geography preflight", "read_geography")]
    return probes


def geography_gate(probe, create: str, insert: str, *, upgrade: str | None = None) -> str:
    """Opt-in Iceberg v3 preflight. A failed write isn't a reader verdict."""
    import urllib.request

    from bench import auth

    name = probe.name("geography")
    table = probe.t(name)
    catalog = probe.pyiceberg()
    probe.sql(create.format(t=table))
    try:
        # Read the catalog response directly: older PyIceberg clients cannot parse geography.
        url = catalog.url(f"namespaces/{probe.ns}/tables/{name}")
        request = urllib.request.Request(
            url, headers={"Authorization": f"Bearer {auth.onelake_token()}"}
        )

        def reload_metadata():
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.load(response)["metadata"]

        if upgrade and reload_metadata()["format-version"] == 2:
            probe.sql(upgrade.format(t=table))
            if reload_metadata()["format-version"] != 3:
                raise Broken("catalog still reports format 2 after explicit v3 upgrade")
        probe.sql(insert.format(t=table))
        meta = reload_metadata()
        schema = next(s for s in meta["schemas"] if s["schema-id"] == meta["current-schema-id"])
        kind = next(f["type"] for f in schema["fields"] if f["name"] == "g")
        snapshot = meta.get("current-snapshot-id")
        if meta["format-version"] != 3 or not kind.startswith("geography"):
            raise Broken(f"catalog returned format {meta['format-version']}, type {kind}")
        if not snapshot or not any(s["snapshot-id"] == snapshot for s in meta["snapshots"]):
            raise Broken("no committed geography snapshot")
        types = probe.sql(f"SELECT typeof(g) FROM {table} LIMIT 1")
        if not types or types[0][0].lower() not in (
            "geography",
            "geography(4326)",
            "geography('ogc:crs84')",
        ):
            raise NoOp(f"expected native geography, got {types}")
        found = probe.sql(f"SELECT id, hex(st_asbinary(g)) FROM {table} ORDER BY id")
        if found != [
            (1, "010100000000000000004052C00000000000004440"),
            (2, "01010000000000000000E0624000000000008040C0"),
            (3, None),
        ]:
            raise NoOp(f"unexpected geography values: {found}")
        return f"OneLake v3 {kind}, snapshot {snapshot}; reads both points and null"
    finally:
        catalog.purge_table((probe.ns, name))


def _merged(path: str, payload: dict) -> dict:
    """A run that asks some probes keeps the client's other readings: its rows replace the rows
    with the same key in the results file, and the rest stay as they were."""
    if not asked() or "rows" not in payload or not os.path.exists(path):
        return payload
    with open(path, encoding="utf-8") as handle:
        kept = json.load(handle).get("rows", [])
    fresh = {row["key"]: row for row in payload["rows"]}
    rows = [fresh.pop(row["key"], row) for row in kept]
    return {**payload, "rows": rows + list(fresh.values())}


def save_results(payload: dict) -> None:
    """Write a probe's readings to $RESULTS_FILE as JSON, for render_readme.py. No-op without it."""
    import datetime as dt

    path = os.environ.get("RESULTS_FILE")
    if not path:
        return
    payload = _merged(path, payload)
    payload = {
        **payload,
        "run": os.environ.get("GITHUB_RUN_ID", "local"),
        "url": "{}/{}/actions/runs/{}".format(
            os.environ.get("GITHUB_SERVER_URL", "https://github.com"),
            os.environ.get("GITHUB_REPOSITORY", "local"),
            os.environ.get("GITHUB_RUN_ID", "local"),
        ),
        "date": dt.datetime.now(dt.UTC).strftime("%Y-%m-%d"),
    }
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=1, default=str)


class Report:
    def __init__(self, reason=None) -> None:
        self.rows: list[dict] = []
        # How an unexpected exception is turned into one line. The default reads the exception
        # itself, which is right for pyiceberg, where the endpoint's message is in the text. The
        # engine probes pass their own, so each engine's error reaches the log in its own words.
        self._reason = reason or (lambda exc: scrub.scrub_exc(exc, 600))

    def record(
        self, group: str, question: str, outcome: str, detail: object, key: str = ""
    ) -> None:
        self.rows.append(
            {
                "key": key,
                "group": group,
                "question": question,
                "outcome": outcome,
                "detail": scrub.scrub(detail),
            }
        )

    def save(self, engine: str, version: str) -> None:
        """The rows, for render_readme.py: see save_results."""
        save_results({"engine": engine, "version": version, "rows": self.rows})

    def run(self, group: str, question: str, fn) -> bool:
        print(f"\n[{len(self.rows) + 1:>2}] {group}: {question}", flush=True)
        key = getattr(fn, "__name__", "")
        try:
            detail = fn() or ""
        except Skip as skip:
            self.record(group, question, SKIPPED, skip, key)
            print(f"     skip       {scrub.scrub(skip)}", flush=True)
            return False
        except Refused as refused:
            self.record(group, question, REFUSED, refused, key)
            print(f"     no         {scrub.scrub(refused)}", flush=True)
            return False
        except NoOp as noop:
            self.record(group, question, NOOP, noop, key)
            print(f"     no-op      {scrub.scrub(noop)}", flush=True)
            return False
        except Broken as broken:
            self.record(group, question, BROKEN, broken, key)
            print(f"     broken     {scrub.scrub(broken)}", flush=True)
            return False
        except Exception as exc:  # noqa: BLE001 - reporting the failure is the job
            message = self._reason(exc)
            # A client-side exception is usually still the endpoint talking back through the
            # client, so the status code in the message decides which it was.
            outcome = REFUSED if _is_server_refusal(message) else BROKEN
            self.record(group, question, outcome, message, key)
            print(f"     {outcome:<10} {message}", flush=True)
            return False
        self.record(group, question, SUPPORTED, detail, key)
        print(f"     supported  {scrub.scrub(detail)}", flush=True)
        return True

    def markdown(self) -> list[str]:
        lines = ["| Area | Question | Supported | What came back |", "|---|---|---|---|"]
        for row in self.rows:
            detail = row["detail"].replace("|", "\\|").replace("\n", " ")[:240]
            lines.append(
                f"| {row['group']} | {row['question']} | {MARK[row['outcome']]} | "
                f"{'`' + detail + '`' if detail else ''} |"
            )
        return lines

    def tally(self) -> dict[str, int]:
        counts = dict.fromkeys(MARK, 0)
        for row in self.rows:
            counts[row["outcome"]] += 1
        return counts


# --------------------------------------------------------------------------------------------
# what the probes write
# --------------------------------------------------------------------------------------------


def iceberg_schema():
    """Two optional columns with field ids from 1 -- pyiceberg's numbering, which this endpoint
    accepts. Declared explicitly rather than inferred from Arrow, so the partition and sort
    probes have real source ids to point at."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import LongType, NestedField

    return Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "v", LongType(), required=False),
    )


def rows(pairs):
    import pyarrow as pa

    return pa.table(
        {
            "id": pa.array([i for i, _ in pairs], pa.int64()),
            "v": pa.array([v for _, v in pairs], pa.int64()),
        }
    )


# --------------------------------------------------------------------------------------------
# partition transforms, column types, type promotion: the same cases for every engine
# --------------------------------------------------------------------------------------------

TEMPORAL = ("year", "month", "day", "hour")
# Rows every engine writes for each transform: (id, value). The two timestamps differ in year,
# month, day and hour, so every temporal transform splits them; truncate(2) splits ap / ba.
TRANSFORM_ROWS = {
    "bucket": [(i, i * 10) for i in range(1, 9)],
    "truncate": [(1, "apple"), (2, "apricot"), (3, "banana")],
    "temporal": [(1, "2025-01-01 10:00:00"), (2, "2026-02-02 11:00:00")],
}

SCALAR_TYPES = ("decimal", "date", "timestamp", "timestamptz", "uuid", "binary")
NESTED_TYPES = ("struct", "list", "map")
# What column x reads back as, normalised by `normalize`, after each engine writes its literal.
TYPE_EXPECTED = {
    "decimal": "12.34",
    "date": "2026-01-02",
    "timestamp": "2026-01-02T03:04:05.123456",
    "timestamptz": "2026-01-02T03:04:05.123456+00:00",
    "uuid": "6f1c2d3e-4b5a-4c6d-8e7f-0123456789ab",
    "binary": "0102",
    "struct": '{"a": 1, "b": "x"}',
    "list": "[1, 2, 3]",
    "map": '{"k": 1}',
}


def _family(kind: str) -> str:
    return "temporal" if kind in TEMPORAL else kind


def transform_case(kind: str):
    """(schema, spec, expected partition count) for one transform: bucket, truncate, or one of
    TEMPORAL. Column 2 holds the value; bucket partitions column 1, the others column 2."""
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import (
        BucketTransform,
        DayTransform,
        HourTransform,
        MonthTransform,
        TruncateTransform,
        YearTransform,
    )
    from pyiceberg.types import LongType, NestedField, StringType, TimestampType

    value_type = {"bucket": LongType(), "truncate": StringType(), "temporal": TimestampType()}
    schema = Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "x", value_type[_family(kind)], required=False),
    )
    transform = {
        "bucket": BucketTransform(4),
        "truncate": TruncateTransform(2),
        "year": YearTransform(),
        "month": MonthTransform(),
        "day": DayTransform(),
        "hour": HourTransform(),
    }[kind]
    source = 1 if kind == "bucket" else 2
    spec = PartitionSpec(PartitionField(source, 1000, transform, f"{kind}_p"))
    rows_ = TRANSFORM_ROWS[_family(kind)]
    if kind == "bucket":
        bucket = BucketTransform(4).transform(LongType())
        parts = len({bucket(i) for i, _ in rows_})
    else:
        parts = 2
    return schema, spec, parts


def transform_arrow(kind: str, schema):
    """TRANSFORM_ROWS for `kind` as an Arrow table matching `schema`, for pyiceberg's append."""
    import datetime as dt

    import pyarrow as pa
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    rows_ = TRANSFORM_ROWS[_family(kind)]
    if kind in TEMPORAL:
        rows_ = [(i, dt.datetime.fromisoformat(v)) for i, v in rows_]
    return pa.Table.from_pylist(
        [{"id": i, "x": v} for i, v in rows_], schema=schema_to_pyarrow(schema)
    )


def type_schema(name: str):
    """(id long, x <the type>) for one TYPE_EXPECTED case."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import (
        BinaryType,
        DateType,
        DecimalType,
        ListType,
        LongType,
        MapType,
        NestedField,
        StringType,
        StructType,
        TimestampType,
        TimestamptzType,
        UUIDType,
    )

    x = {
        "decimal": DecimalType(10, 2),
        "date": DateType(),
        "timestamp": TimestampType(),
        "timestamptz": TimestamptzType(),
        "uuid": UUIDType(),
        "binary": BinaryType(),
        "struct": StructType(
            NestedField(3, "a", LongType(), required=False),
            NestedField(4, "b", StringType(), required=False),
        ),
        "list": ListType(element_id=3, element_type=LongType(), element_required=False),
        "map": MapType(
            key_id=3, key_type=StringType(), value_id=4, value_type=LongType(), value_required=False
        ),
    }[name]
    return Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "x", x, required=False),
    )


def type_arrow(name: str, schema):
    """The one row (1, <TYPE_EXPECTED value>) as an Arrow table matching `schema`."""
    import datetime as dt
    import decimal
    import uuid

    import pyarrow as pa
    from pyiceberg.io.pyarrow import schema_to_pyarrow

    ts = dt.datetime(2026, 1, 2, 3, 4, 5, 123456)
    value = {
        "decimal": decimal.Decimal("12.34"),
        "date": dt.date(2026, 1, 2),
        "timestamp": ts,
        "timestamptz": ts.replace(tzinfo=dt.UTC),
        "uuid": uuid.UUID(TYPE_EXPECTED["uuid"]).bytes,
        "binary": b"\x01\x02",
        "struct": {"a": 1, "b": "x"},
        "list": [1, 2, 3],
        "map": [("k", 1)],
    }[name]
    return pa.Table.from_pylist([{"id": 1, "x": value}], schema=schema_to_pyarrow(schema))


def normalize(name: str, value) -> str:
    """One read-back value as the string TYPE_EXPECTED holds for it."""
    import datetime as dt
    import uuid

    if value is None:
        return "null"
    if name == "uuid":
        if isinstance(value, bytes | bytearray):
            value = uuid.UUID(bytes=bytes(value))
        return str(value)
    if name == "binary":
        return bytes(value).hex()
    if name == "timestamptz" and isinstance(value, dt.datetime):
        return value.astimezone(dt.UTC).isoformat()
    if isinstance(value, dt.date | dt.datetime):
        return value.isoformat()
    if name == "map" and isinstance(value, list):
        value = dict(value)
    if name in NESTED_TYPES:
        return json.dumps(value, sort_keys=True, default=str)
    return str(value)


def type_result(tbl, name: str) -> tuple[str, str, str]:
    """Column x of the table's one row, read through pyiceberg, against TYPE_EXPECTED."""
    try:
        found = tbl.scan(selected_fields=("x",)).to_arrow().to_pylist()
    except Exception as exc:  # noqa: BLE001 - the read-back failing is the answer
        return name, NOOP, f"written; pyiceberg cannot read it: {scrub.scrub_exc(exc, 200)}"
    got = normalize(name, found[0]["x"]) if len(found) == 1 else f"{len(found)} rows"
    if got != TYPE_EXPECTED[name]:
        return name, NOOP, f"expected {TYPE_EXPECTED[name]}, reads {got}"
    return name, SUPPORTED, got


def partition_result(tbl, kind: str, parts: int) -> tuple[str, str, str]:
    """The spec carries the transform and the data files split the rows into `parts`."""
    spec = [str(f.transform) for f in tbl.spec().fields]
    if not any(s.startswith(kind) for s in spec):
        return kind, NOOP, f"the spec is {spec}"
    files = list(tbl.scan().plan_files())
    found = {str(task.file.partition) for task in files}
    count = sum(task.file.record_count for task in files)
    expected = len(TRANSFORM_ROWS[_family(kind)])
    if len(found) != parts or count != expected:
        return (
            kind,
            NOOP,
            f"{len(found)} partition(s) holding {count} row(s), expected {parts} and {expected}",
        )
    return kind, SUPPORTED, f"{spec[0]} over {parts} partitions"


def truncate_kind(table) -> str:
    """How a TRUNCATE committed, from the pyiceberg table after it. Metadata-only means the
    snapshot drops the data files and writes nothing new; the other way is a delete file per data
    file, which every reader then has to apply. render_readme makes "NOT metadata-only" a no:
    TRUNCATE means metadata-only."""
    summary = table.current_snapshot().summary
    counts = {
        k: summary.get(k, "0")
        for k in ("deleted-data-files", "added-data-files", "added-delete-files")
    }
    kind = (
        "metadata-only"
        if counts["added-data-files"] in ("0", None) and counts["added-delete-files"] in ("0", None)
        else "NOT metadata-only"
    )
    return f"{kind}: {summary.operation.value} snapshot, " + ", ".join(
        f"{k} {v}" for k, v in counts.items()
    )


def verdict(results: list[tuple[str, str, str]]) -> str:
    """One probe asking several things: yes only if every one of them is."""
    ok = [label for label, outcome, _ in results if outcome == SUPPORTED]
    refused = [f"{label}: {d}" for label, outcome, d in results if outcome == REFUSED]
    ignored = [f"{label}: {d}" for label, outcome, d in results if outcome == NOOP]
    if refused:
        raise Refused(f"works: {ok or 'none'}; refused: " + "; ".join(refused + ignored))
    if ignored:
        raise NoOp(f"works: {ok or 'none'}; not applied: " + "; ".join(ignored))
    return "all of " + ", ".join(ok)


# Write after partition evolution: these rows land unpartitioned, the spec gains bucket(4, id),
# then the second set is written under the new spec.
EVOLVE_FIRST = [(1, 10), (2, 20)]
EVOLVE_THEN = [(i, i * 10) for i in range(3, 9)]


def evolve_spec(tbl) -> None:
    """Add bucket(4, id) to the table's spec, through pyiceberg."""
    from pyiceberg.transforms import BucketTransform

    with tbl.update_spec() as update:
        update.add_field("id", BucketTransform(4), "id_bucket")


def evolution_check(tbl, engine_count: int | None = None) -> str:
    """Data files sit on both the first spec and the evolved one, and every row reads back."""
    total = len(EVOLVE_FIRST) + len(EVOLVE_THEN)
    current = tbl.spec().spec_id
    if current == 0:
        raise NoOp("the spec never changed")
    on = sorted({task.file.spec_id for task in tbl.scan().plan_files()})
    count = tbl.scan().to_arrow().num_rows
    if on != sorted({0, current}):
        raise NoOp(f"data files on spec(s) {on}, expected 0 and {current}; pyiceberg reads {count}")
    if count != total:
        raise NoOp(f"pyiceberg reads {count} rows, expected {total}")
    if engine_count is not None and engine_count != total:
        raise NoOp(f"pyiceberg reads {total} rows, the engine reads {engine_count}")
    both = ", by pyiceberg and the engine" if engine_count is not None else ""
    return f"data files on specs {on}; all {total} rows read{both}"


def promotion_schema():
    """(id long, c int), for the int -> long promotion."""
    from pyiceberg.schema import Schema
    from pyiceberg.types import IntegerType, LongType, NestedField

    return Schema(
        NestedField(1, "id", LongType(), required=False),
        NestedField(2, "c", IntegerType(), required=False),
    )


def promotion_check(tbl) -> str:
    """After the promotion: c is a long, and the row written as an int still reads 7."""
    kind = str(tbl.schema().find_field("c").field_type)
    if kind != "long":
        raise NoOp(f"returned success and c is still {kind}")
    found = tbl.scan(selected_fields=("c",)).to_arrow().to_pylist()
    if [r["c"] for r in found] != [7]:
        raise NoOp(f"c is long, and the old row reads {found}")
    return "c is long, and the row written as int reads 7"


# --------------------------------------------------------------------------------------------
# reading from the metadata: file pruning, and MAX without the data files
# --------------------------------------------------------------------------------------------

# Four appends by pyiceberg: four data files with ids 1-3, 11-13, 21-23 and 31-33 (v = id * 10).
# Their min/max bounds in the manifests do not overlap. pyiceberg writes the files for every
# engine, so every engine reads the same bounds and only its reader is asked.
# add_files: two rows in a Parquet file no snapshot references, registered into a SEED table.
ADD_FILES_ROWS = [(7, 70), (8, 80)]


def stage_parquet(tbl) -> str:
    """ADD_FILES_ROWS as one Parquet file, written with pyarrow (no Iceberg field ids) into a
    directory of its own under the table's location and referenced by no snapshot: what an
    engine's `add_files` is pointed at. Returns the directory."""
    import uuid

    import pyarrow.parquet as pq

    folder = f"{tbl.location().rstrip('/')}/staged-{uuid.uuid4().hex[:8]}"
    with tbl.io.new_output(f"{folder}/part-0.parquet").create(overwrite=True) as out:
        pq.write_table(rows(ADD_FILES_ROWS), out)
    return folder


def stage_orphan(tbl) -> str:
    """One Parquet file in the table's data directory that no snapshot or metadata file
    references, what remove orphan files is for (a writer that died before its commit leaves
    these). Returns its path; the probe waits a moment so "older than now" includes it."""
    import time
    import uuid

    import pyarrow.parquet as pq

    path = f"{tbl.location().rstrip('/')}/data/orphan-{uuid.uuid4().hex[:8]}.parquet"
    with tbl.io.new_output(path).create(overwrite=True) as out:
        pq.write_table(rows(ADD_FILES_ROWS), out)
    time.sleep(3)
    return path


def utc_now() -> str:
    """Now, UTC, as a SQL timestamp literal's text: "older than now" for the clean-up probes."""
    from datetime import datetime

    return datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")


def orphan_check(tbl, path: str) -> str:
    """After the engine's remove orphan files: the staged file is gone from storage (read from
    storage, not from what the statement returned). The caller then checks the rows."""
    if tbl.io.new_input(path).exists():
        raise NoOp("returned success and the unreferenced file is still in storage")
    return "the unreferenced file is gone from storage"


def expired_files_probe(probe, catalog, expire) -> str:
    """Does the engine's snapshot expiry delete the files only the expired snapshots reached?
    pyiceberg writes the table (seed, overwrite, append), so the seed's data file is reachable
    only from old snapshots and the engine has never loaded the table: it is asked only to
    expire (`expire(table)`, the same call as its expire_snapshots probe). Then storage is read
    for every freed file, and the rows must still be the current snapshot's."""
    if catalog is None:
        raise Skip("the catalog never loaded")
    table = probe.name("expired_files")
    catalog.create_table((probe.ns, table), schema=iceberg_schema())
    probe.created.append(table)
    tbl = catalog.load_table((probe.ns, table))
    tbl.append(rows([(1, 10), (2, 20), (3, 30)]))
    tbl.overwrite(rows([(4, 40)]))
    tbl.append(rows([(5, 50)]))
    freed = freed_files(tbl)
    before = len(tbl.metadata.snapshots)
    expire(table)
    tbl = catalog.load_table((probe.ns, table))
    after = len(tbl.metadata.snapshots)
    if after >= before:
        raise NoOp(f"returned success and history went {before} -> {after}")
    detail = freed_check(tbl, freed, f"history {before} -> {after} snapshot(s)")
    return probe._expect(table, [(4, 40), (5, 50)], detail)


def _reachable(snapshot, io) -> dict[str, set[str]]:
    """The files one snapshot reaches: its manifest list, its manifests, their live entries."""
    manifests = snapshot.manifests(io)
    files = {
        entry.data_file.file_path
        for manifest in manifests
        for entry in manifest.fetch_manifest_entry(io, discard_deleted=True)
    }
    return {
        "manifest lists": {snapshot.manifest_list},
        "manifests": {m.manifest_path for m in manifests},
        "data files": files,
    }


def freed_files(tbl) -> dict[str, set[str]]:
    """What expiring every snapshot but the current one frees: the files older snapshots reach
    and the current one does not."""
    current = tbl.current_snapshot()
    keep = _reachable(current, tbl.io)
    freed: dict[str, set[str]] = {kind: set() for kind in keep}
    for snapshot in tbl.metadata.snapshots:
        if snapshot.snapshot_id == current.snapshot_id:
            continue
        for kind, paths in _reachable(snapshot, tbl.io).items():
            freed[kind] |= paths - keep[kind]
    return freed


def freed_check(tbl, freed: dict[str, set[str]], history: str) -> str:
    """After the engine's expiry: every file only expired snapshots reached is gone from storage
    (read from storage, not from what the statement returned). The caller then checks the rows."""
    if not freed["data files"]:
        raise Broken(f"the fixture freed no data file: {freed}")
    left = {
        kind: sum(1 for p in paths if tbl.io.new_input(p).exists()) for kind, paths in freed.items()
    }
    total = sum(len(paths) for paths in freed.values())
    kept = sum(left.values())
    counts = ", ".join(f"{left[kind]} of {len(paths)} {kind}" for kind, paths in freed.items())
    if kept:
        raise NoOp(f"{history}, and {kept} of {total} freed files are still in storage ({counts})")
    sizes = ", ".join(f"{len(paths)} {kind}" for kind, paths in freed.items())
    return f"{history}; all {total} freed files deleted ({sizes})"


def _cells(rows) -> set[str]:
    """Every value of a listing's rows, lowercased: engines put the name in different columns
    (Spark: namespace, tableName, isTemporary; Trino: Table; DuckDB: name)."""
    cells = (row if isinstance(row, (list, tuple)) else [row] for row in rows)
    return {str(v).lower() for row in cells for v in row}


# The table every engine's listing must name: made once by pyiceberg and kept between runs, so the
# listing has a known table even when no create probe ran, and no other engine's job (they run in
# parallel in the same namespace) adds or drops it mid-listing.
LISTED_TABLE = "listed_by_every_engine"


def tables_listed(catalog, ns: str, how: str, fetch) -> str:
    """The engine's own listing of namespace `ns` (`fetch()`, its rows) names LISTED_TABLE. An
    empty answer with no error is a no: it reads as an empty namespace."""
    import contextlib

    from pyiceberg.exceptions import TableAlreadyExistsError

    if not catalog.table_exists((ns, LISTED_TABLE)):
        # another engine's job may make it first
        with contextlib.suppress(TableAlreadyExistsError):
            catalog.create_table((ns, LISTED_TABLE), schema=iceberg_schema())
    rows = fetch()
    if LISTED_TABLE not in _cells(rows):
        quiet = ", and no error" if not rows else ""
        raise NoOp(f"{how} returned {len(rows)} row(s) without `{LISTED_TABLE}`{quiet}")
    return f"{how}: `{LISTED_TABLE}` among {len(rows)} table(s)"


def namespaces_listed(ns: str, rows, how: str) -> str:
    """The engine's own listing of the catalog's namespaces has the probe namespace."""
    if ns.lower() not in _cells(rows):
        quiet = ", and no error" if not rows else ""
        raise NoOp(f"{how} returned {len(rows)} row(s) without `{ns}`{quiet}")
    return f"{how}: `{ns}` among {len(rows)} namespace(s)"


# An engine that refuses to remove a file younger than 24 hours (Spark's RemoveOrphanFiles
# procedure, StarRocks' minimum retention) is asked about a file staged by an earlier run: one
# table per engine that stays between runs, its staged file's path and time in a table property.
AGED_TABLE = "aged_orphans_{engine}"
AGED_PROPERTY = "bench.aged-orphan"
AGED_MIN_SECONDS = 24 * 3600 + 600  # the engines' 24 hours, and 10 minutes for the clocks


def _stage_aged(tbl) -> None:
    import time

    import pyarrow.parquet as pq

    at = int(time.time())
    path = f"{tbl.location().rstrip('/')}/data/orphan-aged-{at}.parquet"
    with tbl.io.new_output(path).create(overwrite=True) as out:
        pq.write_table(rows(ADD_FILES_ROWS), out)
    with tbl.transaction() as txn:
        txn.set_properties({AGED_PROPERTY: f"{path}|{at}"})


def aged_orphan(catalog, ns: str, engine: str, seed: list[tuple]) -> tuple[str, str, float]:
    """(table, path, age in seconds) of the unreferenced file an earlier run staged in this
    engine's aged table, once it is 24 hours old. Until then, Skip; with none staged (the
    first run, or the last one removed it), stage one and Skip."""
    import time

    table = AGED_TABLE.format(engine=engine)
    if not catalog.table_exists((ns, table)):
        catalog.create_table((ns, table), schema=iceberg_schema()).append(rows(seed))
    tbl = catalog.load_table((ns, table))
    path, _, at = tbl.properties.get(AGED_PROPERTY, "").rpartition("|")
    if path and at and tbl.io.new_input(path).exists():
        age = time.time() - float(at)
        if age >= AGED_MIN_SECONDS:
            return table, path, age
        raise Skip(
            f"the unreferenced file in {table} is {age / 3600:.1f} h old; this engine removes "
            "only files older than 24 h, so it is asked by a run 24 h after the staging one"
        )
    _stage_aged(tbl)
    raise Skip(
        f"staged an unreferenced file in {table}; this engine removes only files older than "
        "24 h, so it is asked by a run 24 h from now"
    )


def restage_aged(catalog, ns: str, table: str) -> None:
    """After an engine was asked: a new unreferenced file, for the next run 24 hours on."""
    _stage_aged(catalog.load_table((ns, table)))


def aged_cutoff(engine_now, age: float) -> str:
    """A timestamp literal, in the engine's own clock and zone, just after the staged file was
    written: the file is older than it, and it is 24 hours before the engine's now."""
    from datetime import timedelta

    return (engine_now - timedelta(seconds=age - 300)).strftime("%Y-%m-%d %H:%M:%S")


STATS_FILES = [[(i, i * 10) for i in range(base + 1, base + 4)] for base in (0, 10, 20, 30)]
PRUNE_ID = 22
PRUNE_EXPECTED = [(220,)]
MAX_EXPECTED = [(33,)]


# The partitioned stats table: the same four files, each one day of an identity-partitioned DATE
# column `d` -- the usual layout of an event table, merged on its key and its day.
STATS_DAYS = ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]


def stats_layout(partitioned: bool | str = False) -> dict:
    """create_table's schema (and partition_spec) for the stats table. partitioned=True: identity
    on a DATE `d`; partitioned="ts": day(ts) on a TIMESTAMP `ts`, the hidden partitioning of an
    event table."""
    if not partitioned:
        return {"schema": iceberg_schema()}
    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import DayTransform, IdentityTransform
    from pyiceberg.types import DateType, NestedField, TimestampType

    if partitioned == "ts":
        schema = Schema(
            *iceberg_schema().fields, NestedField(3, "ts", TimestampType(), required=False)
        )
        spec = PartitionSpec(PartitionField(3, 1000, DayTransform(), "ts_day"))
        return {"schema": schema, "partition_spec": spec}

    schema = Schema(*iceberg_schema().fields, NestedField(3, "d", DateType(), required=False))
    spec = PartitionSpec(PartitionField(3, 1000, IdentityTransform(), "d"))
    return {"schema": schema, "partition_spec": spec}


def day_rows(triples):
    """(id, v, day) triples as an Arrow table for the partitioned stats table."""
    from datetime import date

    import pyarrow as pa

    return pa.table(
        {
            "id": pa.array([t[0] for t in triples], pa.int64()),
            "v": pa.array([t[1] for t in triples], pa.int64()),
            "d": pa.array([date.fromisoformat(t[2]) for t in triples], pa.date32()),
        }
    )


def write_stats_files(tbl, partitioned: bool | str = False) -> None:
    """STATS_FILES into an empty table, one append and one data file each; partitioned, file n
    is all of day STATS_DAYS[n]. partitioned="ts": the files carry no column statistics
    (write.metadata.metrics.default=none), so only the day(ts) partition value can prune them."""
    if partitioned == "ts":
        import datetime as dt

        import pyarrow as pa

        with tbl.transaction() as tx:
            tx.set_properties({"write.metadata.metrics.default": "none"})
        for day, pairs in zip(STATS_DAYS, STATS_FILES, strict=True):
            at = dt.datetime.fromisoformat(f"{day}T12:00:00")
            tbl.append(
                pa.table(
                    {
                        "id": pa.array([i for i, _ in pairs], pa.int64()),
                        "v": pa.array([v for _, v in pairs], pa.int64()),
                        "ts": pa.array([at] * len(pairs), pa.timestamp("us")),
                    }
                )
            )
        return
    for day, pairs in zip(STATS_DAYS, STATS_FILES, strict=True):
        if partitioned:
            tbl.append(day_rows([(i, v, day) for i, v in pairs]))
        else:
            tbl.append(rows(pairs))


def merge_source(rows_) -> str:
    """The batch of a partitioned MERGE as a SELECT every SQL engine here reads alike."""
    values = ", ".join(
        f"(CAST({i} AS BIGINT), CAST({v} AS BIGINT), CAST('{d}' AS DATE))" for i, v, d in rows_
    )
    return f"SELECT * FROM (VALUES {values}) AS s(id, v, d)"


def remove_data_files(tbl, keep_id: int | None = None, keep_ids=()) -> str:
    """Delete the data files from storage and leave the metadata as it is. With keep_id (or
    keep_ids), the file whose bounds hold each id stays. An engine that answers after this never
    opened the others."""
    from pyiceberg.expressions import EqualTo

    ids = [keep_id] if keep_id is not None else list(keep_ids)
    files = [task.file.file_path for task in tbl.scan().plan_files()]
    keep = set()
    for i in ids:
        keep |= {task.file.file_path for task in tbl.scan(row_filter=EqualTo("id", i)).plan_files()}
    if len(files) != len(STATS_FILES) or len(keep) != len(ids):
        raise Broken(
            f"expected {len(STATS_FILES)} data files, one each holding ids {ids}; "
            f"found {len(files)} and {len(keep)}"
        )
    gone = [path for path in files if path not in keep]
    for path in gone:
        tbl.io.delete(path)
    left = [path for path in gone if tbl.io.new_input(path).exists()]
    if left:
        raise Broken(f"{len(left)} data file(s) still in storage after the delete")
    return f"{len(gone)} of {len(files)} data files deleted"


# MERGE pruning. The batch of an upsert names its keys, so a target data file whose bounds hold
# none of them cannot match and need not be read. ONE: the keys fall in one file. GAP: the keys
# fall in the first and last files, nothing in between -- a daily file merged with a backlog --
# so pruning by the batch's min/max alone reads every file (delta-rs' merge does: dbt-polars#76).
MERGE_ONE = [(22, 999), (24, 240)]  # 22 updates the third file's row, 24 is new
MERGE_ONE_KEEP = (22,)
MERGE_GAP = [(2, 777), (32, 777)]  # both update: the first file's and the last file's
MERGE_GAP_KEEP = (2, 32)
# The same batches with their day, for the partitioned table (ON t.id = s.id AND t.d = s.d):
# one day, and a late-arriving old day merged with today's.
MERGE_DAY = [(22, 999, "2026-01-03"), (24, 240, "2026-01-03")]
MERGE_LATE = [(2, 777, "2026-01-01"), (32, 777, "2026-01-04")]


# Dynamic partition overwrite: one day of new rows into the date-partitioned stats table. Only
# 2026-01-03 is replaced (22 rewritten, 25 new, 21 and 23 gone); the other three days are kept.
OVERWRITE_DAY = [(22, 999, "2026-01-03"), (25, 250, "2026-01-03")]

# A batch with two rows for one key. The SQL standard (and Spark, Trino, pyiceberg's upsert)
# fails such a MERGE: applying one of the two silently writes data the batch never decided.
MERGE_DUP = [(1, 100), (1, 200)]
MERGE_OK = [(1, 100), (99, 990)]


def _table_rows(tbl, with_day: bool = False) -> list[tuple]:
    cols = ("id", "v", "d") if with_day else ("id", "v")
    out = []
    for r in tbl.refresh().scan().to_arrow().to_pylist():
        out.append(tuple(str(r[c]) if c == "d" else r[c] for c in cols))
    return sorted(out)


# Writes to a branch. pyiceberg creates branch BRANCH at the stats table's head; the engine then
# writes to the branch only, as a write-audit-publish job does. Main must not move.
BRANCH = "audit"
BRANCH_INSERT = [(4, 40)]
BRANCH_DELETE_ID = 1
BRANCH_MERGE = [(1, 777), (9, 90)]


def make_branch(tbl) -> None:
    """Branch BRANCH at the table's current snapshot, made by pyiceberg."""
    tbl.manage_snapshots().create_branch(tbl.current_snapshot().snapshot_id, BRANCH).commit()


def _stats_rows() -> list[tuple]:
    return sorted(p for pairs in STATS_FILES for p in pairs)


def branch_expected(kind: str) -> list[tuple]:
    rows = _stats_rows()
    if kind == "insert":
        return sorted(rows + BRANCH_INSERT)
    if kind == "delete":
        return [r for r in rows if r[0] != BRANCH_DELETE_ID]
    new = dict(rows)
    new.update(dict(BRANCH_MERGE))
    return sorted(new.items())


def branch_check(tbl, kind: str, how: str) -> str:
    """After the engine's write to BRANCH: the branch holds the written rows, main is unchanged."""
    tbl = tbl.refresh()
    ref = tbl.metadata.refs.get(BRANCH)
    if ref is None:
        raise NoOp(f"{how} returned success and the branch `{BRANCH}` is gone")
    on_branch = sorted(
        (r["id"], r["v"]) for r in tbl.scan(snapshot_id=ref.snapshot_id).to_arrow().to_pylist()
    )
    on_main = _table_rows(tbl)
    if on_main != _stats_rows():
        raise Refused(f"{how} changed main ({len(on_main)} rows), not only the branch")
    want = branch_expected(kind)
    if on_branch != want:
        raise NoOp(
            f"{how} returned success and the branch holds {len(on_branch)} rows, "
            f"expected {len(want)}"
        )
    return f"{how}: the branch has the change, main is unchanged"


def same_table(tbl, uuid, result: str) -> str:
    """A whole-table overwrite keeps the table and replaces its data: the same table uuid after.
    A drop and a fresh create is not an overwrite."""
    if tbl.refresh().metadata.table_uuid != uuid:
        raise Refused(f"{result}, but as a NEW table: dropped and re-created, not overwritten")
    return f"{result}; same table"


def partition_overwrite_check(tbl, how: str) -> str:
    """After the engine's overwrite of OVERWRITE_DAY: that day holds only the batch, every other
    day what it held."""
    day = OVERWRITE_DAY[0][2]
    kept = [
        (i, v, d)
        for d, pairs in zip(STATS_DAYS, STATS_FILES, strict=True)
        for i, v in pairs
        if d != day
    ]
    expected = sorted(kept + list(OVERWRITE_DAY))
    got = _table_rows(tbl, with_day=True)
    if got == expected:
        return f"{how}: day {day} replaced, the other {len(STATS_DAYS) - 1} days untouched"
    if got == sorted(OVERWRITE_DAY):
        raise NoOp(f"{how} replaced the whole table, not only day {day}: {len(got)} rows left")
    raise NoOp(f"{how} left {len(got)} rows, expected {len(expected)}: {got[:8]}")


def merge_duplicates(tbl, merge, valid) -> str:
    """`merge()` runs a MERGE whose batch has two rows for id 1 into the stats table. Failing is
    the right answer, with the table unchanged; `valid()` runs a MERGE with one row per key on a
    fresh table, so an engine with no MERGE at all is told apart."""
    before = _table_rows(tbl)
    try:
        merge()
    except Exception as exc:  # noqa: BLE001 - the engine's error is the answer
        message = str(exc) if isinstance(exc, Refused) else scrub.scrub_exc(exc, 400)
        try:
            valid()
        except Exception as again:  # noqa: BLE001
            text = str(again) if isinstance(again, Refused) else scrub.scrub_exc(again, 400)
            raise Refused(f"no MERGE: one row per key fails too: {text}") from None
        if _table_rows(tbl) != before:
            raise Refused(f"failed, but the table changed anyway: {message}") from None
        return f"refused, table unchanged: {message}"
    got = [r for r in _table_rows(tbl) if r[0] == 1]
    raise Refused(f"accepted two batch rows for id 1 and wrote {got}, picking one silently")


# count(*) from the metadata: every data file deleted, the rows come from the record counts.
COUNT_EXPECTED = [(12,)]

# Pruning through a partition transform: the "ts" stats table, day(ts), no column statistics.
# The other days' files are deleted; the engine sums v over 2026-01-03 by `ts` alone.
TS_DAY = "2026-01-03"
TS_FROM = "2026-01-03 00:00:00"
TS_TO = "2026-01-04 00:00:00"
TS_EXPECTED = [(660,)]  # v of ids 21, 22, 23


def remove_files_except_day(tbl, day: str = TS_DAY) -> str:
    """Delete every data file of the "ts" stats table but day's, picked by its partition value
    (the files have no column statistics to pick them by)."""
    import datetime as dt

    want = (dt.date.fromisoformat(day) - dt.date(1970, 1, 1)).days
    files = [task.file for task in tbl.scan().plan_files()]
    keep = [f.file_path for f in files if f.partition[0] == want]
    if len(files) != len(STATS_FILES) or len(keep) != 1:
        raise Broken(
            f"expected {len(STATS_FILES)} data files, one of day {day}; "
            f"found {len(files)} and {len(keep)}"
        )
    gone = [f.file_path for f in files if f.file_path not in keep]
    for path in gone:
        tbl.io.delete(path)
    return f"{len(gone)} of {len(files)} data files deleted, column statistics off"


# Reading another engine's deletes: a table Spark keeps, whose deletes are merge-on-read position
# delete files Spark wrote. Every engine must read the rows those files leave.
MOR_TABLE = "mor_deletes_by_spark"
MOR_SEED = [(i, i * 10) for i in range(1, 7)]
MOR_DELETED = (2, 5)
MOR_EXPECTED = [r for r in MOR_SEED if r[0] not in MOR_DELETED]
MOR_PROPERTIES = {
    "format-version": "2",
    "write.delete.mode": "merge-on-read",
    "write.update.mode": "merge-on-read",
    "write.merge.mode": "merge-on-read",
}


def mor_fixture(catalog, ns: str) -> str:
    """The table with Spark's position deletes; Skip until a Spark run has written them."""
    if not catalog.table_exists((ns, MOR_TABLE)):
        raise Skip(f"{MOR_TABLE} is written by the Spark job (its read_mor_deletes probe); not yet")
    tbl = catalog.load_table((ns, MOR_TABLE))
    deletes = sum(len(task.delete_files) for task in tbl.scan().plan_files())
    if not deletes:
        raise Broken(f"{MOR_TABLE} has no delete files to read")
    return MOR_TABLE


def mor_read_check(rows, how: str) -> str:
    got = sorted((int(r[0]), int(r[1])) for r in rows)
    if got != MOR_EXPECTED:
        raise NoOp(f"{how} reads {got}, expected {MOR_EXPECTED} (ids {MOR_DELETED} deleted)")
    return f"{how}: {len(got)} rows, ids {MOR_DELETED} deleted by Spark's position delete files"


def merge_without_files(tbl, keep_ids, pairs, merge, control, intact) -> str:
    """`merge()` upserts `pairs` on id after every data file but those holding keep_ids is gone
    from storage. Success with the right rows means the merge never opened the others; `control`
    reads every row, so it must fail (else the engine skips missing files, proving nothing).
    On a failure `intact()` runs the same MERGE on a fresh table with every file present: if that
    fails too the engine cannot run this MERGE at all, which says nothing about pruning."""
    from pyiceberg.expressions import In

    gone = remove_data_files(tbl, keep_ids=keep_ids)
    ids = [p[0] for p in pairs]
    want = sorted((p[0], p[1]) for p in pairs)
    label = f"MERGE of ids {ids}"
    try:
        merge()
    except Exception as exc:  # noqa: BLE001 - the engine's error is the answer
        message = str(exc) if isinstance(exc, Refused) else scrub.scrub_exc(exc, 400)
        try:
            intact()
        except Exception as again:  # noqa: BLE001
            text = str(again) if isinstance(again, Refused) else scrub.scrub_exc(again, 400)
            raise Refused(f"{label} fails even with every data file present: {text}") from None
        raise Refused(
            f"{label} works with every data file present and fails with {gone}, so it opens "
            f"them: {message}"
        ) from None
    tbl = tbl.refresh()
    got = sorted(
        (r["id"], r["v"]) for r in tbl.scan(row_filter=In("id", ids)).to_arrow().to_pylist()
    )
    if got != want:
        raise NoOp(f"{label} returned success and ids {ids} hold {got}, expected {want}")
    try:
        found = control()
    except Exception:  # noqa: BLE001 - failing is what the control is for
        return f"{label} works with {gone}; a full scan fails, as it should"
    raise Broken(
        f"{label} works, and a full scan also works with {gone} ({found}): "
        "the engine skips missing files, so this proves nothing"
    )


def read_without_files(label: str, query, expected: list[tuple], control, gone: str) -> str:
    """The engine's read (`query`), after remove_data_files. The right answer means the engine
    never opened the deleted files. `control` reads every row, so it must fail. If it works, the
    engine skips missing files, and the right answer proves nothing."""
    try:
        got = query()
    except Exception as exc:  # noqa: BLE001 - the engine's error is the answer
        message = str(exc) if isinstance(exc, Refused) else scrub.scrub_exc(exc, 400)
        raise Refused(f"{label} fails with {gone}, so it opens them: {message}") from None
    if got != expected:
        raise Refused(f"{label} with {gone} returns {got}, expected {expected}")
    try:
        found = control()
    except Exception:  # noqa: BLE001 - failing is what the control is for
        return f"{label} returns {got} with {gone}; a full scan fails, as it should"
    raise Broken(
        f"{label} returns {got}, and a full scan also works with {gone} ({found}): "
        "the engine skips missing files, so this proves nothing"
    )
