"""What can each engine's SQL say? Runs a probe file on an engine and grades it:

    python sql_probes.py run <engine> <parts dir>
    python sql_probes.py grid <parts dir> [--write]    # --write: docs/data/sql.json, the SQL tab

Iceblood is asked DuckDB's file and LakeSail Spark's, unchanged: each speaks that dialect, so a
difference between the two columns is a difference between the engines.

The shared transformations.sql examples follow each dialect's file. Persistent tables are
Iceberg tables in OneLake, through the REST catalog and the bench's own
connections. `dev` and `prod` in the files are the namespaces sqlprobe_<engine>_dev and _prod.
The tables are made once; after a TRY, the ones it changed (their metadata file moved) are made
again.

A probe file is plain SQL with marker comments. Statements are separated by blank lines.

    -- SETUP                     CREATE TABLEs, then what every session starts with (variables)
    -- PROBE <id> <need>         one thing a data engineer needs
    -- TRY native|workaround: <how>
    -- EXPECT <json rows>        what the last statement returns, in any order
    -- EXPECT ERROR <text>       or: the last statement fails, with this text in the message

A probe's grade is its best passing TRY, `no` when none passes. The grade is never written by hand:
a TRY counts only when its last statement returns the expected rows.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
import traceback
from datetime import UTC, datetime
from importlib import metadata
from pathlib import Path

from bench import scrub

REPO = Path(__file__).resolve().parents[2]
PROBES = REPO / "sql_probes"
# The probe file each engine is asked, in the grid's column order.
ENGINES = {
    "duckdb": "duckdb.sql",
    "iceblood": "duckdb.sql",
    "spark": "spark.sql",
    "lakesail": "spark.sql",
    "polars": "polars.sql",
}
# The network's answer, not the engine's: asked once more.
TRANSIENT = re.compile(r"was lost|timed? ?out|connection (reset|closed)|\b(429|50[0234])\b", re.I)
PAGE_DATA = REPO / "docs" / "data" / "sql.json"
PAGE_ENGINE = {"spark": "pyspark_iceberg"}  # the page's names: every other one is <engine>_iceberg
# A probe's group on the page, by the number its id starts with.
GROUPS = {
    "Names from a variable": (1, 2, 3, 4),
    "Functions": (5, 6, 7),
    "Columns as data": (8, 9),
    "Control": (10, 11),
    "Transformations": (12, 13, 14, 15, 16, 17, 18, 19),
}
GRADES = ("native", "workaround")
PEOPLE_CSV = "1,ann,1.5\n2,bob,2.5\n"


def parse(text: str) -> dict:
    """{"params", "setup": [statement], "probes": [{"id", "need", "tries": [...]}]}"""
    out: dict = {"params": {}, "setup": [], "probes": []}
    statements: list[str] | None = None
    for block in re.split(r"\n\s*\n", text):
        sql = []
        for line in block.strip().splitlines():
            marker = re.match(r"-- (PARAMS|SETUP|PROBE|TRY|EXPECT)\b\s*(.*)", line)
            if not marker:
                if not line.startswith("--"):
                    sql.append(line)
                continue
            kind, rest = marker.groups()
            if kind == "PARAMS":
                out["params"] = json.loads(rest)
            elif kind == "SETUP":
                statements = out["setup"]
            elif kind == "PROBE":
                key, need = rest.split(" ", 1)
                out["probes"].append({"id": key, "need": need, "tries": []})
            elif kind == "TRY":
                grade, how = rest.split(": ", 1)
                if grade not in GRADES:
                    raise ValueError(f"unknown grade in: {line}")
                statements = []
                out["probes"][-1]["tries"].append(
                    {"grade": grade, "how": how, "expect": None, "statements": statements}
                )
            else:
                expect = {"error": rest[6:]} if rest.startswith("ERROR ") else json.loads(rest)
                out["probes"][-1]["tries"][-1]["expect"] = expect
        if sql:
            if statements is None:
                raise ValueError(f"SQL before SETUP: {sql[0]}")
            statements.append("\n".join(sql).rstrip().removesuffix(";"))
    return out


def one_line(text: object, limit: int = 300) -> str:
    return scrub.scrub(re.sub(r"\s+", " ", str(text)).strip())[:limit]


def same(found: list, expected: list) -> bool:
    left = [list(row) for row in expected]
    for row in found:
        if list(row) not in left:
            return False
        left.remove(list(row))
    return not left


def refusal(exc: Exception, limit: int = 300) -> str:
    """Never empty: some engines raise with no message."""
    return one_line(exc, limit) or f"{type(exc).__name__}, no message: {one_line(repr(exc), limit)}"


def attempt(execute, setup: list[str], trial: dict) -> dict:
    """{"passed", "said"}: `said` is the rows or the error a pass rests on, else why it failed. A
    SETUP statement the engine refuses (a variable, say) only matters to a TRY that then fails, and
    is quoted in its reason."""
    refused = []
    for statement in setup:
        try:
            execute(statement)
        except Exception as exc:  # noqa: BLE001
            refused.append(f"setup `{one_line(statement, 60)}`: {refusal(exc, 160)}")
    passed, said = _attempt(execute, trial)
    return {"passed": passed, "said": said if passed else " | ".join([said, *refused])}


def _attempt(execute, trial: dict) -> tuple[bool, str]:
    *before, last = trial["statements"]
    expect = trial["expect"]
    for statement in before:
        try:
            execute(statement)
        except Exception as exc:  # noqa: BLE001 - the engine's refusal IS the result
            return False, refusal(exc)
    try:
        rows = execute(last)
    except Exception as exc:  # noqa: BLE001
        stopped = isinstance(expect, dict) and expect["error"] in str(exc)
        return stopped, refusal(exc)
    if isinstance(expect, dict):
        return False, f"no error, returned {one_line(rows)}"
    if same(rows, expect):
        return True, f"returned {one_line(rows)}"
    return False, f"returned {one_line(rows)}, expected {expect}"


def grade(tries: list[dict]) -> str:
    passed = {t["grade"] for t in tries if t["passed"]}
    return next((g for g in GRADES if g in passed), "no")


def rename(text: str, engine: str) -> str:
    """`dev`, `prod` and `dev_new` as this engine's own namespaces in the shared lakehouse."""
    return re.sub(r"\b(dev|prod)(_new)?\b", rf"{prefix(engine)}\1\2", text)


def prefix(engine: str) -> str:
    return f"sqlprobe_{engine}_"


def spark_sql(spark, params: dict):
    def execute(sql: str) -> list[tuple]:
        used = {name: params[name] for name in re.findall(r":(p_\w+)", sql)}
        return [tuple(row) for row in spark.sql(sql, args=used or None).collect()]

    return execute


class DuckDB:
    packages = ("duckdb",)
    con = None

    def __init__(self, cfg):
        self.cfg = cfg

    def fresh(self, params: dict, *, namespace: str | None = None):
        from types import SimpleNamespace

        import duckdb

        from bench import auth
        from bench.capability.engines.duckdb_iceberg import attach

        if self.con:
            self.con.close()
        self.con = con = duckdb.connect()
        attach(SimpleNamespace(sql=con.execute), self.cfg, auth.onelake_token())
        con.execute(f"USE onelake.{namespace or prefix('duckdb') + 'prod'}")
        return lambda sql: con.execute(sql).fetchall()


class Iceblood:
    packages = ("iceblood",)
    con = None

    def __init__(self, cfg):
        self.cfg = cfg

    def fresh(self, params: dict, *, namespace: str | None = None):
        from bench import auth
        from bench.config import ICEBERG_ENDPOINT
        from bench.tpch.engines.iceblood_iceberg import connect

        if self.con:
            self.con.close()
        self.con = con = connect(auth.onelake_token())
        con.execute(
            f"ATTACH '{self.cfg.warehouse}' AS onelake (TYPE iceberg, URI '{ICEBERG_ENDPOINT}', "
            "TOKEN getenv('AZURE_STORAGE_TOKEN'), STAGE_CREATE_TABLES false)"
        )
        con.execute(f"USE onelake.{namespace or prefix('iceblood') + 'prod'}")
        return lambda sql: con.execute(sql).fetchall()


class Spark:
    packages = ("pyspark",)

    def __init__(self, cfg):
        from bench.capability.engines.pyspark_iceberg import PysparkCapability

        class Session(PysparkCapability):
            def _extra_config(self) -> dict[str, str]:
                # Without Iceberg's SQL extension, which no probe needs: with it, CREATE FUNCTION
                # with a parameter raises an UnsupportedOperationException that has no message.
                return {**super()._extra_config(), "spark.sql.extensions": ""}

        self.engine = Session(cfg)
        self.engine.setup()

    def fresh(self, params: dict):
        # A new session drops variables, temp views and temp functions.
        spark = self.engine.session.newSession()
        return spark_sql(spark, params)


class LakeSail:
    packages = ("pysail", "pyspark-client")

    def __init__(self, cfg):
        from bench.capability.engines.lakesail_iceberg import LakesailIceberg

        self.engine = LakesailIceberg(cfg)
        self.engine.setup()

    def fresh(self, params: dict):
        from pyspark.sql import SparkSession

        _, port = self.engine._server.listening_address
        spark = SparkSession.builder.remote(f"sc://localhost:{port}").create()
        return spark_sql(spark, params)


class Polars:
    packages = ("polars", "pyiceberg")

    def __init__(self, cfg):
        self.cfg = cfg

    def fresh(self, params: dict):
        import polars as pl

        from bench import auth

        ctx = pl.SQLContext().register_catalog(
            "lake",
            auth.catalog(self.cfg),
            storage_options={"bearer_token": auth.onelake_token()},
        )

        def execute(sql: str) -> list[tuple]:
            # Polars refuses a parameter the statement does not use.
            used = {name: params[name] for name in re.findall(r"\$(\w+)", sql) if name in params}
            return ctx.execute(sql, params=used or None).collect().rows()

        return execute


CLIENTS = {
    "duckdb": DuckDB,
    "iceblood": Iceblood,
    "spark": Spark,
    "lakesail": LakeSail,
    "polars": Polars,
}


class Tables:
    """The SETUP tables in OneLake, seen through pyiceberg: made by the engine asked, put back
    between TRYs."""

    def __init__(self, catalog, engine: str, setup: list[str]):
        self.catalog = catalog
        self.namespaces = [f"{prefix(engine)}{name}" for name in ("dev", "prod")]
        self.scratch = f"{prefix(engine)}dev_new"
        self.create, self.session = {}, []
        for statement in setup:
            made = re.match(r"(?i)(?:create table|insert into) (?:lake\.)?(\w+)\.(\w+)", statement)
            if made:
                self.create.setdefault(made.groups(), []).append(statement)
            else:
                self.session.append(statement)
        self.seen: dict[tuple, str] = {}

    def _drop(self, name: tuple) -> None:
        try:
            self.catalog.purge_table(name)
        except Exception:  # noqa: BLE001 - purge needs more than drop
            self.catalog.drop_table(name)

    def clear(self) -> None:
        for namespace in [*self.namespaces, self.scratch]:
            if self.catalog.namespace_exists(namespace):
                for name in self.catalog.list_tables(namespace):
                    self._drop(name)
        if self.catalog.namespace_exists(self.scratch):
            self.catalog.drop_namespace(self.scratch)
        self.seen = {}

    def _make(self, name: tuple, execute) -> None:
        for left in (2, 1, 0):
            try:
                for statement in self.create[name]:
                    execute(statement)
                return
            except Exception as exc:  # noqa: BLE001 - OneLake drops a request now and then
                if not left:
                    raise
                print(f"  making {name[1]} again: {one_line(exc)}")
                if self.catalog.table_exists(name):
                    self._drop(name)

    def restore(self, execute) -> None:
        """A table that cannot be made is the harness's failure, not an answer, so it raises."""
        for namespace in self.namespaces:
            self.catalog.create_namespace_if_not_exists(namespace)
            for name in self.catalog.list_tables(namespace):
                if tuple(name) not in self.create or self.catalog.load_table(
                    name
                ).metadata_location != self.seen.get(tuple(name)):
                    self._drop(name)
                    self.seen.pop(tuple(name), None)
        for name in self.create:
            if name not in self.seen or not self.catalog.table_exists(name):
                self._make(name, execute)
                self.seen[name] = self.catalog.load_table(name).metadata_location
        if self.catalog.namespace_exists(self.scratch):
            for name in self.catalog.list_tables(self.scratch):
                self._drop(name)
            self.catalog.drop_namespace(self.scratch)


def load_spec(engine: str) -> dict:
    text = "\n\n".join(
        (PROBES / name).read_text(encoding="utf-8")
        for name in (ENGINES[engine], "transformations.sql")
    )
    return parse(rename(text, engine))


def run(engine: str, parts: Path) -> int:
    parts = parts.resolve()
    parts.mkdir(parents=True, exist_ok=True)
    from bench import auth
    from bench.config import Config

    cfg = Config.from_env()
    spec = load_spec(engine)
    tables = Tables(auth.catalog(cfg), engine, spec["setup"])
    os.chdir(tempfile.mkdtemp())
    Path("people.csv").write_text(PEOPLE_CSV, encoding="utf-8")
    tables.clear()
    for namespace in tables.namespaces:
        tables.catalog.create_namespace_if_not_exists(namespace)
    client = CLIENTS[engine](cfg)
    versions = {name: metadata.version(name) for name in client.packages}
    if engine == "polars":
        from bench.polars_build import polars_version

        versions["polars"] = polars_version()
    if engine == "iceblood":
        from bench.tpch.engines.iceblood_iceberg import iceblood_version

        versions["iceblood"] = iceblood_version()
    print(engine, versions)
    for probe in spec["probes"]:
        for trial in probe["tries"]:
            tables.restore(client.fresh(spec["params"]))
            result = attempt(client.fresh(spec["params"]), tables.session, trial)
            if not result["passed"] and TRANSIENT.search(result["said"]):
                print(f"  asking {probe['id']} again: {result['said']}")
                tables.restore(client.fresh(spec["params"]))
                result = attempt(client.fresh(spec["params"]), tables.session, trial)
            trial["passed"] = result["passed"]
            trial["said"] = result["said"].replace(prefix(engine), "")
        probe["grade"] = grade(probe["tries"])
        print(f"\n{probe['grade'].upper():<11} {probe['id']} {probe['need']}")
        for trial in probe["tries"]:
            word = "passes" if trial["passed"] else "fails"
            print(f"    {trial['grade']}, {trial['how']}: {word}, {trial['said']}")
    tables.clear()
    part = {"engine": engine, "versions": versions, "probes": spec["probes"]}
    (parts / f"{engine}.json").write_text(json.dumps(part, indent=1), encoding="utf-8")
    return 0


def grid(parts: list[dict]) -> str:
    heads = [f"{p['engine']} {next(iter(p['versions'].values()))}" for p in parts]
    lines = ["| Need | " + " | ".join(heads) + " |", "|---|" + "---|" * len(parts)]
    for row in zip(*(p["probes"] for p in parts), strict=True):
        grades = " | ".join(r["grade"] for r in row)
        lines.append(f"| {row[0]['id']} {row[0]['need']} | {grades} |")
    return "\n".join(lines)


def note(probe: dict) -> str:
    """The cell's hover: how it is done, or what was tried and what the engine said."""
    best = next((t for t in probe["tries"] if t["grade"] == probe["grade"] and t["passed"]), None)
    first = probe["tries"][0]
    if best and (probe["grade"] == "native" or first is best):
        return best["how"]
    said = f"{first['how']}: {one_line(first['said'], 200)}"
    return f"{best['how']}. Not directly: {said}" if best else said


def page_data(parts: list[dict], run: dict) -> dict:
    """The capability grids' shape (docs/index.html, renderCapability)."""
    names = [PAGE_ENGINE.get(p["engine"], f"{p['engine']}_iceberg") for p in parts]
    outcome = {"native": "supported", "workaround": "workaround", "no": "no"}
    rows = []
    for asked in zip(*(p["probes"] for p in parts), strict=True):
        number = int(re.match(r"\d+", asked[0]["id"]).group())
        rows.append(
            {
                "group": next(g for g, numbers in GROUPS.items() if number in numbers),
                "label": asked[0]["need"],
                "cells": {
                    name: {"o": outcome[probe["grade"]], "n": note(probe)}
                    for name, probe in zip(names, asked, strict=True)
                },
            }
        )
    engines = {
        name: {"version": next(iter(p["versions"].values())), **run}
        for name, p in zip(names, parts, strict=True)
    }
    return {"engines": engines, "groups": list(GROUPS), "rows": rows}


def main(argv: list[str]) -> int:
    if argv[0] == "run":
        code = 1
        try:
            code = run(argv[1], Path(argv[2]))
        except Exception:  # noqa: BLE001 - printed, then exit 1
            print(scrub.scrub(traceback.format_exc()))
        # Sail's server threads are not daemons: leaving normally would hang.
        sys.stdout.flush()
        os._exit(code)
    parts = [json.loads(p.read_text(encoding="utf-8")) for p in Path(argv[1]).rglob("*.json")]
    parts.sort(key=lambda p: list(ENGINES).index(p["engine"]))
    print(grid(parts))
    if "--write" in argv:
        if [p["engine"] for p in parts] != list(ENGINES):
            raise SystemExit("--write needs a part of every engine")
        run_id = os.environ["GITHUB_RUN_ID"]
        repo = os.environ["GITHUB_REPOSITORY"]
        meta = {
            "run": run_id,
            "url": f"https://github.com/{repo}/actions/runs/{run_id}",
            "date": datetime.now(UTC).strftime("%Y-%m-%d"),
        }
        text = json.dumps(page_data(parts, meta), indent=1, ensure_ascii=False)
        PAGE_DATA.write_text(text + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
