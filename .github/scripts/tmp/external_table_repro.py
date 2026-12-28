"""TEMPORARY: a table over existing CSV files, for one feature request in Polars and one in Iceblood."""

import sys
from pathlib import Path

for day, n in (("2026-01-01", 1), ("2026-01-02", 2)):
    folder = Path(f"events/dt={day}")
    folder.mkdir(parents=True)
    (folder / "part.csv").write_text(f"{n},{n * 10}\n")
root = Path("events").resolve().as_posix()

COLS = "id BIGINT, v BIGINT, dt VARCHAR"
GLUE = f"PARTITIONED BY (dt) WITH (format = 'csv', location = '{root}')"
CASES = {
    "CREATE EXTERNAL TABLE, Hive": [
        "CREATE EXTERNAL TABLE t1 (id BIGINT, v BIGINT) PARTITIONED BY (dt STRING) "
        f"ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION '{root}'",
        "SELECT * FROM t1",
    ],
    "CREATE EXTERNAL TABLE, minimal": [
        f"CREATE EXTERNAL TABLE t2 ({COLS}) STORED AS CSV LOCATION '{root}'",
        "SELECT * FROM t2",
    ],
    "CREATE TABLE, the glue extension's form": [
        f"CREATE TABLE t3 ({COLS}) {GLUE}",
        "SELECT * FROM t3",
        f"ALTER TABLE t3 ADD PARTITION (dt = '2026-01-01') LOCATION '{root}/dt=2026-01-01'",
        "SELECT * FROM t3",
    ],
    "the same, no PARTITIONED BY": [
        f"CREATE TABLE t4 (id BIGINT, v BIGINT) WITH (format = 'csv', location = '{root}')",
        "SELECT * FROM t4",
    ],
}
VIEW = {
    "polars": f"SELECT * FROM read_csv('{root}/**/*.csv', has_header => false, "
    "schema => {'id': 'BIGINT', 'v': 'BIGINT'}, hive_partitioning => true)",
    "duck": f"SELECT * FROM read_csv('{root}/**/*.csv', header = false, "
    "columns = {'id': 'BIGINT', 'v': 'BIGINT'}, hive_partitioning = true)",
}


def show(ask, key):
    cases = CASES | {
        "read_csv": [VIEW[key]],
        "a view": [f"CREATE VIEW v1 AS {VIEW[key]}", "SELECT * FROM v1 WHERE dt = '2026-01-02'"],
    }
    for how, statements in cases.items():
        print(f"\n## {how}")
        for sql in statements:
            print(" ", sql.replace(root, "<root>"))
            try:
                print("   ->", ask(sql))
            except Exception as exc:  # noqa: BLE001
                print(f"   -> {type(exc).__name__}: {str(exc).splitlines()[0]}")


engine = sys.argv[1]
if engine == "polars":
    import polars as pl

    print("polars", pl.__version__)
    import inspect

    for scan in (pl.scan_csv, pl.scan_parquet):
        print(scan.__name__, [a for a in inspect.signature(scan).parameters if "hive" in a])
    ctx = pl.SQLContext()
    show(lambda sql: ctx.execute(sql).lazy().collect().rows(), "polars")
else:
    from importlib.metadata import version

    print(engine, version(engine))
    if engine == "iceblood":
        import iceblood

        con = iceblood.connect(init=False)
        con.execute("ATTACH ':memory:' AS lab")
        con.execute("USE lab")
    else:
        con = __import__(engine).connect()
    show(lambda sql: con.sql(sql).fetchall() if sql[0] == "S" else con.execute(sql) and "ok", "duck")
