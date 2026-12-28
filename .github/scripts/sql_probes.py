"""What can each engine's SQL say? Runs sql_probes/<engine>.sql and grades it:

    python sql_probes.py run <duckdb|spark|polars> <parts dir>
    python sql_probes.py grid <parts dir>

A probe file is plain SQL with marker comments. Statements are separated by blank lines.

    -- SETUP                     run before every TRY, on an empty database
    -- PROBE <id> <need>         one thing a data engineer needs
    -- TRY native|workaround: <how>
    -- EXPECT <json rows>        what the last statement returns, in any order
    -- EXPECT ERROR <text>       or: the last statement fails, with this text in the message

A probe's grade is its best passing TRY, `no` when none passes. The grade is never written by hand:
a TRY counts only when its last statement returns the expected rows. Needs no OneLake and no secret.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from importlib import metadata
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
PROBES = REPO / "sql_probes"
ENGINES = ("duckdb", "spark", "polars")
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
    return re.sub(r"\s+", " ", str(text)).strip()[:limit]


def same(found: list, expected: list) -> bool:
    left = [list(row) for row in expected]
    for row in found:
        if list(row) not in left:
            return False
        left.remove(list(row))
    return not left


def attempt(execute, setup: list[str], trial: dict) -> str:
    """'' when the TRY does what it says, else why not. A failing SETUP is a bug here, not an
    answer, so it raises."""
    for statement in setup:
        execute(statement)
    *before, last = trial["statements"]
    expect = trial["expect"]
    try:
        for statement in before:
            execute(statement)
    except Exception as exc:  # noqa: BLE001 - the engine's refusal IS the result
        return one_line(exc)
    try:
        rows = execute(last)
    except Exception as exc:  # noqa: BLE001
        if isinstance(expect, dict) and expect["error"] in str(exc):
            return ""
        return one_line(exc)
    if isinstance(expect, dict):
        return f"no error, returned {one_line(rows)}"
    return "" if same(rows, expect) else f"returned {one_line(rows)}, expected {expect}"


def grade(tries: list[dict]) -> str:
    passed = {t["grade"] for t in tries if not t["error"]}
    return next((g for g in GRADES if g in passed), "no")


class DuckDB:
    packages = ("duckdb",)

    def fresh(self, params: dict):
        import duckdb

        con = duckdb.connect()
        return lambda sql: con.execute(sql).fetchall()


class Spark:
    packages = ("pyspark", "delta-spark")

    def __init__(self):
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.master("local[2]")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.sources.default", "delta")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
        )
        self.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        self.spark.sparkContext.setLogLevel("OFF")

    def fresh(self, params: dict):
        # A new session drops variables, temp views and temp functions; schemas are shared.
        spark = self.spark.newSession()
        for (name,) in spark.sql("SHOW SCHEMAS").collect():
            if name != "default":
                spark.sql(f"DROP SCHEMA {name} CASCADE")
        return lambda sql: [tuple(row) for row in spark.sql(sql).collect()]


class Polars:
    packages = ("polars", "pyiceberg")

    def fresh(self, params: dict):
        import polars as pl
        from pyiceberg.catalog.sql import SqlCatalog

        path = Path(tempfile.mkdtemp(dir=".")).resolve()
        catalog = SqlCatalog("lake", uri=f"sqlite:///{path}/c.db", warehouse=f"file://{path}")
        ctx = pl.SQLContext().register_catalog("lake", catalog)

        def execute(sql: str) -> list[tuple]:
            # Polars refuses a parameter the statement does not use.
            used = {name: params[name] for name in re.findall(r"\$(\w+)", sql) if name in params}
            return ctx.execute(sql, params=used or None).collect().rows()

        return execute


def run(engine: str, parts: Path) -> int:
    parts = parts.resolve()
    parts.mkdir(parents=True, exist_ok=True)
    spec = parse((PROBES / f"{engine}.sql").read_text(encoding="utf-8"))
    os.chdir(tempfile.mkdtemp())
    Path("people.csv").write_text(PEOPLE_CSV, encoding="utf-8")
    client = {"duckdb": DuckDB, "spark": Spark, "polars": Polars}[engine]()
    versions = {name: metadata.version(name) for name in client.packages}
    print(engine, versions)
    for probe in spec["probes"]:
        for trial in probe["tries"]:
            trial["error"] = attempt(client.fresh(spec["params"]), spec["setup"], trial)
        probe["grade"] = grade(probe["tries"])
        print(f"\n{probe['grade'].upper():<11} {probe['id']} {probe['need']}")
        for trial in probe["tries"]:
            print(f"    {trial['grade']}, {trial['how']}: {trial['error'] or 'passes'}")
    part = {"engine": engine, "versions": versions, "probes": spec["probes"]}
    (parts / f"{engine}.json").write_text(json.dumps(part, indent=1), encoding="utf-8")
    return 0


def grid(parts: list[dict]) -> str:
    parts = sorted(parts, key=lambda p: ENGINES.index(p["engine"]))
    heads = [f"{p['engine']} {next(iter(p['versions'].values()))}" for p in parts]
    lines = ["| Need | " + " | ".join(heads) + " |", "|---|" + "---|" * len(parts)]
    for row in zip(*(p["probes"] for p in parts), strict=True):
        grades = " | ".join(r["grade"] for r in row)
        lines.append(f"| {row[0]['id']} {row[0]['need']} | {grades} |")
    return "\n".join(lines)


def main(argv: list[str]) -> int:
    if argv[0] == "run":
        return run(argv[1], Path(argv[2]))
    found = sorted(Path(argv[1]).rglob("*.json"))
    print(grid([json.loads(p.read_text(encoding="utf-8")) for p in found]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
