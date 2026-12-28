"""TEMPORARY: read_csv() taking its files from a query, for one issue in Polars and one in Iceblood."""

import sys
from pathlib import Path

Path("a.csv").write_text("x\n1\n")
Path("b.csv").write_text("x\n2\n")
Path("not_listed.csv").write_text("x\n999\n")
Path("files.csv").write_text("path\na.csv\nb.csv\n")

COMMON = {
    "a literal list": "SELECT * FROM read_csv(['a.csv', 'b.csv'])",
}
POLARS = {
    "a subquery": "SELECT * FROM read_csv((SELECT ARRAY_AGG(path) FROM read_csv('files.csv')))",
    "IN-style subquery": "SELECT * FROM read_csv((SELECT path FROM read_csv('files.csv')))",
    "a parameter": "SELECT * FROM read_csv($files)",
    "LATERAL": "SELECT c.* FROM read_csv('files.csv') AS l, LATERAL read_csv(l.path) AS c",
}
DUCK = {
    "a subquery": "SELECT * FROM read_csv((SELECT list(path) FROM read_csv('files.csv')))",
    "LATERAL": "SELECT c.* FROM read_csv('files.csv') AS l, LATERAL read_csv(l.path) AS c",
    "LATERAL, one column": "SELECT c.x FROM read_csv('files.csv') l, LATERAL read_csv(l.path) c",
    "no LATERAL keyword": "SELECT c.x FROM read_csv('files.csv') l, read_csv(l.path) c",
    "a variable": "SELECT * FROM read_csv(getvariable('files'))",
}


def show(cases, ask):
    for how, sql in cases.items():
        print(f"\n{how}\n  {sql}")
        try:
            print("  ->", ask(sql))
        except Exception as exc:  # noqa: BLE001
            print(f"  -> {type(exc).__name__}: {exc}")


engine = sys.argv[1]
if engine == "polars":
    import polars as pl

    print("polars", pl.__version__)
    ctx = pl.SQLContext()

    def ask(sql):
        params = {"files": ["a.csv", "b.csv"]} if "$files" in sql else None
        return ctx.execute(sql, params=params).lazy().collect().rows()

    show(COMMON | POLARS, ask)
else:
    module = __import__(engine)
    from importlib.metadata import version

    print(engine, version(engine))
    con = module.connect()
    con.sql("SET VARIABLE files = (SELECT list(path) FROM read_csv('files.csv'))")
    show(COMMON | DUCK, lambda sql: con.sql(sql).fetchall())
