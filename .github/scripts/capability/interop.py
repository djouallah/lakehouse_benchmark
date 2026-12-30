"""Interop on the OneLake Iceberg REST catalog: each engine writes, every engine reads it back.

    python interop.py write <client> <parts dir>
    python interop.py read <client> <parts dir>      every table the write parts name
    python interop.py clean <parts dir>
    python interop.py publish <parts dir> [--write]  the grid; --write saves it for the site

Two small tables per writer, in a namespace of their own:

    plain    decimal, date, timestamp, text and nulls, no partition spec
    changed  the same rows partitioned by date, then DELETE, UPDATE, ADD COLUMN and an INSERT that
             fills the new column

A writer that refuses a column type, the partitioning or a step goes on without it, and the part
says so: `expected` holds what was really written, so a reader is never blamed for a writer's gap.
The rows a reader returns are compared as values, not counted. Sessions and SQL are the capability
probes' own (catalog_capability_<client>.py).
"""

from __future__ import annotations

import datetime as dt
import importlib
import json
import os
import sys
from decimal import Decimal, InvalidOperation
from pathlib import Path

from harness import BROKEN, REFUSED, SKIPPED, SUPPORTED, NoOp, Refused
from render_readme import SITE_KEY

from bench import auth, scrub
from bench.charts import API_LABEL, LABEL
from bench.config import Config
from bench.report import leak_check

REPO = Path(__file__).resolve().parents[3]
RESULTS = REPO / "results" / "interop"
PAGE_DATA = REPO / "docs" / "data" / "interop.json"
NAMESPACE = "_bench_interop"

CLIENTS = {
    "spark": "SparkCapability",
    "polars": "PolarsCapability",
    "duckdb": "DuckDBCapability",
    "sail": "SailCapability",
    "chdb": "ChdbCapability",
    "databend": "DatabendCapability",
    "iceblood": "IcebloodCapability",
    "pyiceberg": "PyicebergCapability",
}
KINDS = {"plain": "Plain table", "changed": "Partitioned, then changed"}

COLUMNS = ("id", "amount", "d", "ts", "name")
# The columns to try, widest first: a type the engine cannot write must not cost it the table.
VARIANTS = (COLUMNS, ("id", "amount", "d", "name"), ("id", "d", "name"), ("id", "name"))
# Before 1970, microseconds, a decimal at its full precision, text outside ASCII, a row of nulls.
ROWS = (
    {
        "id": 1,
        "amount": "12.34",
        "d": "2026-01-02",
        "ts": "2026-01-02 03:04:05.123456",
        "name": "plain",
    },
    {
        "id": 2,
        "amount": "-0.01",
        "d": "1969-12-31",
        "ts": "1969-12-31 23:59:59.999999",
        "name": "déjà vu",
    },
    {"id": 3, "amount": None, "d": None, "ts": None, "name": None},
    {
        "id": 4,
        "amount": "99999999.99",
        "d": "2026-01-02",
        "ts": "2026-06-30 12:00:00.000000",
        "name": 'a, "b"',
    },
)
LATER = {
    "id": 5,
    "amount": "5.00",
    "d": "2026-01-03",
    "ts": "2026-01-03 00:00:00.000000",
    "name": "late",
    "extra": 500,
}

ANSI = {
    "id": "BIGINT",
    "amount": "DECIMAL(10, 2)",
    "d": "DATE",
    "ts": "TIMESTAMP",
    "name": "VARCHAR",
    "extra": "BIGINT",
}
SPARK = {**ANSI, "ts": "TIMESTAMP_NTZ", "name": "STRING"}
CHDB = {
    "id": "Int64",
    "amount": "Nullable(Decimal(10, 2))",
    "d": "Nullable(Date32)",
    "ts": "Nullable(DateTime64(6))",
    "name": "Nullable(String)",
    "extra": "Nullable(Int64)",
}
TYPES = {"spark": SPARK, "sail": SPARK, "chdb": CHDB}


def one_line(text: object, limit: int = 400) -> str:
    flat = " ".join(scrub.scrub(str(text)).split())
    return flat if len(flat) <= limit else flat[: limit - 1] + "…"


# --------------------------------------------------------------------------------------------
# values: the drivers return Python types, strings or JSON numbers for the same column
# --------------------------------------------------------------------------------------------


def norm(column: str, value):
    """One value as text every driver can agree on; what cannot be read as its type stays as it is,
    so it never equals the expected one."""
    if value is None:
        return None
    try:
        if column in ("id", "extra"):
            return str(int(value))
        if column == "amount":
            exact = Decimal(str(value))
            return str(exact.quantize(Decimal("0.01"))) if exact == round(exact, 2) else str(exact)
        if column == "d":
            return dt.date.fromisoformat(str(value)).isoformat()
        if column == "ts":
            stamp = (
                value
                if isinstance(value, dt.datetime)
                else dt.datetime.fromisoformat(str(value).strip())
            )
            if stamp.tzinfo:
                stamp = stamp.astimezone(dt.UTC).replace(tzinfo=None)
            return stamp.isoformat(sep=" ", timespec="microseconds")
    except (ValueError, TypeError, InvalidOperation):
        pass
    return str(value)


def normalize(columns, rows) -> list[list]:
    out = [[norm(c, v) for c, v in zip(columns, row, strict=True)] for row in rows]
    return sorted(out, key=lambda row: [(v is not None, v or "") for v in row])


def project(columns, rows) -> list[list]:
    return normalize(columns, [[row.get(c) for c in columns] for row in rows])


def difference(expected: list[list], found: list[list]) -> str:
    """Empty when equal, else the rows on one side only."""
    if expected == found:
        return ""
    missing = [r for r in expected if r not in found]
    extra = [r for r in found if r not in expected]
    if not missing and not extra:
        return f"expected {len(expected)} rows, read {len(found)}"
    return f"expected {missing}, read {extra}"


# --------------------------------------------------------------------------------------------
# the clients
# --------------------------------------------------------------------------------------------


class SqlClient:
    def __init__(self, client: str, probe):
        self.client, self.probe = client, probe
        self.types = TYPES.get(client, ANSI)

    def select(self, columns, rows) -> str:
        def literal(column, value):
            text = "NULL" if value is None else f"'{value}'"
            if column in ("id", "extra") and value is not None:
                text = str(value)
            return f"CAST({text} AS {self.types[column]}) AS {column}"

        return " UNION ALL ".join(
            "SELECT " + ", ".join(literal(c, row.get(c)) for c in columns) for row in rows
        )

    def create(self, what: str, columns, partitioned: bool) -> str:
        by = getattr(self.probe, "partition_by", "PARTITIONED BY")
        if self.client == "chdb":
            by = "PARTITION BY"
        return self.probe._create(
            what,
            ", ".join(f"{c} {self.types[c]}" for c in columns),
            f" {by} (d)" if partitioned else "",
        )

    def insert(self, table: str, columns, rows) -> None:
        self.probe.sql(f"INSERT INTO {self.probe.t(table)} {self.select(columns, rows)}")

    def delete(self, table: str) -> None:
        self.probe.sql(f"DELETE FROM {self.probe.t(table)} WHERE id = 1")

    def update(self, table: str) -> None:
        t = self.probe.t(table)
        change = "name = 'changed' WHERE id = 2"
        self.probe.sql(
            f"ALTER TABLE {t} UPDATE {change}"
            if self.client == "chdb"
            else f"UPDATE {t} SET {change}"
        )

    def add_column(self, table: str) -> None:
        self.probe.sql(f"ALTER TABLE {self.probe.t(table)} ADD COLUMN extra {self.types['extra']}")

    def read(self, table: str, columns) -> list[tuple]:
        return self.probe.sql(f"SELECT {', '.join(columns)} FROM {self.probe.t(table)}")


class PyicebergClient:
    """The same tables through pyiceberg's API."""

    def __init__(self, client: str, probe):
        self.client, self.probe = client, probe

    def _arrow(self, table, columns, rows):
        import pyarrow as pa
        from pyiceberg.io.pyarrow import schema_to_pyarrow

        parse = {
            "amount": Decimal,
            "d": dt.date.fromisoformat,
            "ts": dt.datetime.fromisoformat,
        }
        data = [
            {c: None if row.get(c) is None else parse.get(c, lambda v: v)(row[c]) for c in columns}
            for row in rows
        ]
        return pa.Table.from_pylist(data, schema=schema_to_pyarrow(table.schema()))

    def create(self, what: str, columns, partitioned: bool) -> str:
        from pyiceberg.partitioning import PartitionField, PartitionSpec
        from pyiceberg.schema import Schema
        from pyiceberg.transforms import IdentityTransform
        from pyiceberg.types import (
            DateType,
            DecimalType,
            LongType,
            NestedField,
            StringType,
            TimestampType,
        )

        types = {
            "id": LongType(),
            "amount": DecimalType(10, 2),
            "d": DateType(),
            "ts": TimestampType(),
            "name": StringType(),
        }
        schema = Schema(
            *(NestedField(i, c, types[c], required=False) for i, c in enumerate(columns, 1))
        )
        kwargs = {}
        if partitioned:
            source = columns.index("d") + 1
            kwargs["partition_spec"] = PartitionSpec(
                PartitionField(source, 1000, IdentityTransform(), "d")
            )
        return self.probe._create(what, schema, **kwargs)

    def _do(self, what: str, table: str, fn) -> None:
        self.probe.call(what, lambda: fn(self.probe.iceberg(table)))

    def insert(self, table: str, columns, rows) -> None:
        self._do("append", table, lambda t: t.append(self._arrow(t, columns, rows)))

    def delete(self, table: str) -> None:
        self._do("delete('id = 1')", table, lambda t: t.delete("id = 1"))

    def update(self, table: str) -> None:
        import pyarrow as pa

        def change(t) -> None:
            row = t.scan(row_filter="id = 2").to_arrow()
            at = row.schema.get_field_index("name")
            name = pa.array(["changed"], row.schema.field(at).type)
            t.overwrite(row.set_column(at, row.schema.field(at), name), overwrite_filter="id = 2")

        self._do("overwrite(id = 2)", table, change)

    def add_column(self, table: str) -> None:
        from pyiceberg.types import LongType

        def add(t) -> None:
            with t.update_schema() as schema:
                schema.add_column("extra", LongType())

        self._do("update_schema().add_column", table, add)

    def read(self, table: str, columns) -> list[tuple]:
        found = self.probe.call(
            "scan().to_arrow()",
            lambda: self.probe.iceberg(table).scan(selected_fields=tuple(columns)).to_arrow(),
        )
        return [tuple(row[c] for c in columns) for row in found.to_pylist()]


def connect(client: str, namespace: str = NAMESPACE):
    """The client's session on `namespace`, and its version."""
    module = importlib.import_module(f"catalog_capability_{client}")
    probe = getattr(module, CLIENTS[client])(Config.from_env())
    probe.ns = namespace
    run = f"{os.environ.get('GITHUB_RUN_ID', 'local')}_{os.environ.get('GITHUB_RUN_ATTEMPT', '1')}"
    probe.name = lambda what: f"{client}_{run}_{what}"
    auth.catalog(probe.cfg).create_namespace_if_not_exists(namespace)
    scrub.safe_print(f"{client}: {probe.session()}")
    kind = PyicebergClient if client == "pyiceberg" else SqlClient
    return kind(client, probe), str(probe.version)


# --------------------------------------------------------------------------------------------
# write
# --------------------------------------------------------------------------------------------


def write_table(engine, kind: str, tables: list[str]) -> dict:
    """One table as far as the engine can take it. `tables` collects every one it created."""
    skipped: list[dict] = []
    did: list[str] = []
    table, columns, attempt = None, (), 0
    for variant in VARIANTS:
        for partitioned in (True, False) if kind == "changed" and "d" in variant else (False,):
            attempt += 1
            step = f"{', '.join(variant)}{' partitioned by d' if partitioned else ''}"
            try:
                made = engine.create(f"{kind}{attempt}", variant, partitioned)
                tables.append(made)
                engine.insert(made, variant, ROWS)
            except (Refused, NoOp) as exc:
                skipped.append({"step": step, "why": one_line(exc)})
                continue
            table, columns = made, variant
            did.append(f"created with {step}")
            break
        if table:
            break
    out = {"table": table, "columns": list(columns), "did": did, "skipped": skipped}
    if table is None:
        return {**out, "expected": []}

    rows = [dict(row) for row in ROWS]
    if kind == "changed":
        for step in ("delete", "update", "add_column", "insert"):
            if step == "insert" and "extra" not in columns:
                continue
            try:
                if step == "insert":
                    engine.insert(table, columns, [LATER])
                else:
                    getattr(engine, step)(table)
            except (Refused, NoOp) as exc:
                skipped.append({"step": step, "why": one_line(exc)})
                continue
            did.append(step)
            if step == "delete":
                rows = [r for r in rows if r["id"] != 1]
            elif step == "update":
                rows = [{**r, "name": "changed"} if r["id"] == 2 else r for r in rows]
            elif step == "add_column":
                columns = (*columns, "extra")
            else:
                rows.append(LATER)
    return {**out, "columns": list(columns), "expected": project(columns, rows)}


def check_written(catalog, entry: dict) -> str:
    """What pyiceberg reads where it differs from what the writer was told to write."""
    columns = entry["columns"]
    try:
        found = catalog.load_table((NAMESPACE, entry["table"])).scan(selected_fields=tuple(columns))
        rows = [[row[c] for c in columns] for row in found.to_arrow().to_pylist()]
    except Exception as exc:  # noqa: BLE001 - pyiceberg's own cell reports it
        scrub.safe_print(f"  pyiceberg cannot check it: {one_line(scrub.scrub_exc(exc))}")
        return ""
    return difference(entry["expected"], normalize(columns, rows))


def write(client: str, parts: Path) -> int:
    part = {"phase": "write", "client": client, "version": "", "tables": {}, "created": []}
    try:
        engine, part["version"] = connect(client)
        catalog = auth.catalog(engine.probe.cfg)
        for kind in KINDS:
            entry = write_table(engine, kind, part["created"])
            if entry["table"]:
                entry["problem"] = check_written(catalog, entry)
            part["tables"][kind] = entry
            scrub.safe_print(f"{client}/{kind}: {json.dumps(entry, ensure_ascii=False)}")
        return 0
    except Exception as exc:  # noqa: BLE001 - the part says why nothing was written
        part["error"] = one_line(scrub.scrub_exc(exc))
        print(f"::error::{client} could not write: {part['error']}")
        return 1
    finally:
        save(parts / f"write_{client}.json", part)


# --------------------------------------------------------------------------------------------
# read
# --------------------------------------------------------------------------------------------


def not_written(part: dict | None, kind: str) -> str:
    """Why there is nothing of this writer's to read, or empty."""
    if part is None:
        return "not written: the writer's job left no result"
    if part.get("error"):
        return f"not written: {part['error']}"
    entry = part["tables"].get(kind) or {}
    if not entry.get("table"):
        why = "; ".join(s["why"] for s in entry.get("skipped", []))
        return f"not written: {why}"
    if entry.get("problem"):
        return f"not written as asked: pyiceberg {entry['problem']}"
    return ""


def read_cell(engine, entry: dict) -> dict:
    try:
        rows = engine.read(entry["table"], entry["columns"])
    except (Refused, NoOp) as exc:
        return {"o": REFUSED, "n": one_line(exc)}
    except Exception as exc:  # noqa: BLE001 - the driver, not the engine's answer
        return {"o": BROKEN, "n": one_line(scrub.scrub_exc(exc))}
    if wrong := difference(entry["expected"], normalize(entry["columns"], rows)):
        return {"o": REFUSED, "n": one_line(f"wrong values: {wrong}")}
    return {"o": SUPPORTED}


def read(client: str, parts: Path) -> int:
    part = {"phase": "read", "client": client, "version": "", "cells": {}}
    written = load(parts, "write")
    try:
        engine, part["version"] = connect(client)
        for writer, theirs in written.items():
            for kind in KINDS:
                if why := not_written(theirs, kind):
                    cell = {"o": SKIPPED, "n": one_line(why)}
                else:
                    cell = read_cell(engine, theirs["tables"][kind])
                part["cells"][f"{writer}/{kind}"] = cell
                scrub.safe_print(f"{client} reads {writer}/{kind}: {cell['o']} {cell.get('n', '')}")
        return 0
    except Exception as exc:  # noqa: BLE001 - the part says why nothing was read
        part["error"] = one_line(scrub.scrub_exc(exc))
        print(f"::error::{client} could not read: {part['error']}")
        return 1
    finally:
        save(parts / f"read_{client}.json", part)


# --------------------------------------------------------------------------------------------
# parts, teardown, the grid
# --------------------------------------------------------------------------------------------


def save(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, indent=1, ensure_ascii=False)
    path.write_text(scrub.scrub(text) + "\n", encoding="utf-8")
    leak_check([path])


def load(parts: Path, phase: str) -> dict[str, dict]:
    found = {}
    for client in CLIENTS:
        path = parts / f"{phase}_{client}.json"
        if path.exists():
            found[client] = json.loads(path.read_text(encoding="utf-8"))
    return found


def clean(parts: Path, namespace: str = NAMESPACE) -> int:
    catalog = auth.catalog(Config.from_env())
    for part in load(parts, "write").values():
        for table in part["created"]:
            try:
                catalog.purge_table((namespace, table))
                scrub.safe_print(f"dropped {table}")
            except Exception as exc:  # noqa: BLE001 - teardown is best effort
                scrub.safe_print(f"left {table}: {one_line(scrub.scrub_exc(exc), 160)}")
    return 0


def missing(entry: dict) -> str:
    """What the writer's table lacks, for its row label: a yes on it proves that much less."""
    if not entry.get("table"):
        return ""
    steps = {s["step"] for s in entry["skipped"]}
    lacks = [c for c in COLUMNS if c not in entry["columns"]]
    if any(step.endswith("partitioned by d") for step in steps) and not any(
        done.endswith("partitioned by d") for done in entry["did"]
    ):
        lacks.append("partitions")
    names = {"delete": "DELETE", "update": "UPDATE", "add_column": "new column", "insert": "INSERT"}
    lacks += [name for step, name in names.items() if step in steps]
    return f" (no {', '.join(lacks)})" if lacks else ""


def grid(written: dict[str, dict], read_: dict[str, dict], run: dict) -> dict:
    """The site's grid, in the capability grid's shape: a column per reader, a row per writer and
    table."""
    label = {**LABEL, **API_LABEL}
    readers = [c for c in CLIENTS if c in read_]
    rows = []
    for kind, group in KINDS.items():
        for writer in [c for c in CLIENTS if c in written]:
            cells = {}
            for reader in readers:
                part = read_[reader]
                cell = part["cells"].get(f"{writer}/{kind}")
                if cell is None:
                    cell = {"o": BROKEN, "n": part.get("error") or "no reading"}
                cells[SITE_KEY[reader]] = cell
            entry = written[writer].get("tables", {}).get(kind) or {}
            row = {
                "group": group,
                "label": f"Written by {label[SITE_KEY[writer]]}{missing(entry)}",
                "cells": cells,
            }
            if entry.get("table") and entry.get("skipped"):
                row["without"] = [s["step"] for s in entry["skipped"]]
            rows.append(row)

    def yes(key: str) -> int:
        return sum(r["cells"][key]["o"] == SUPPORTED for r in rows)

    order = sorted((SITE_KEY[c] for c in readers), key=lambda k: -yes(k))
    for row in rows:
        row["cells"] = {k: row["cells"][k] for k in order}
    version = {SITE_KEY[c]: read_[c]["version"] for c in readers}
    return {
        "engines": {k: {"version": version[k], **run} for k in order},
        "groups": list(KINDS.values()),
        "rows": rows,
    }


def this_run() -> dict:
    run_id = os.environ.get("GITHUB_RUN_ID", "local")
    server = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    return {
        "run": run_id,
        "url": f"{server}/{os.environ.get('GITHUB_REPOSITORY', 'local')}/actions/runs/{run_id}",
        "date": dt.datetime.now(dt.UTC).strftime("%Y-%m-%d"),
    }


def publish(parts: Path, write_: bool) -> int:
    written, read_ = load(parts, "write"), load(parts, "read")
    run = this_run()
    out = grid(written, read_, run)
    mark = {SUPPORTED: "yes", REFUSED: "**no**", SKIPPED: "—", BROKEN: "?"}
    names = {**LABEL, **API_LABEL}
    lines = ["## Interop: each engine reads every engine's tables", ""]
    lines.append("| Table | " + " | ".join(names[k] for k in out["engines"]) + " |")
    lines.append("|---|" + "---|" * len(out["engines"]))
    notes = []
    for row in out["rows"]:
        title = f"{row['label']}, {row['group'].lower()}"
        lines.append(
            f"| {title} | " + " | ".join(mark[c["o"]] for c in row["cells"].values()) + " |"
        )
        if row.get("without"):
            notes.append(f"- {title}: written without {'; '.join(row['without'])}")
        notes += [
            f"- {title}, read by {names[k]}: {c['n']}"
            for k, c in row["cells"].items()
            if c.get("n")
        ]
    text = "\n".join([*lines, "", *notes]) + "\n"
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as handle:
            handle.write(text)
    if write_:
        save(RESULTS / f"{run['run']}.json", {**run, "written": written, "read": read_})
        save(PAGE_DATA, out)
    return 0


def main(argv: list[str]) -> int:
    match argv:
        case ["write", client, parts] if client in CLIENTS:
            return write(client, Path(parts))
        case ["read", client, parts] if client in CLIENTS:
            return read(client, Path(parts))
        case ["clean", parts]:
            return clean(Path(parts))
        case ["publish", parts, *flags]:
            return publish(Path(parts), "--write" in flags)
    raise SystemExit(__doc__)


if __name__ == "__main__":
    code = main(sys.argv[1:])
    sys.stdout.flush()
    sys.stderr.flush()
    # Sail's gRPC threads and a Spark JVM outlive main and would hold the job open.
    os._exit(code)
