# ruff: noqa: E501
"""TEMPORARY: minimal repros for two Iceblood issues. `local` needs nothing, `onelake` the lakehouse."""

import sys
import urllib.request
import uuid
from importlib.metadata import version
from pathlib import Path

import iceblood

print("iceblood", version("iceblood"))


def ask(con, sql, hide=""):
    print("\n ", sql.replace(hide, "<root>") if hide else sql)
    try:
        print(
            "   ->",
            con.sql(sql).fetchall() if not sql.startswith("CREATE") else con.execute(sql) and "ok",
        )
    except Exception as exc:  # noqa: BLE001
        text = str(exc).splitlines()[0]
        print(f"   -> {type(exc).__name__}: {text.replace(hide, '<root>') if hide else text}")


def filename_filter():
    Path("good.csv").write_text("1,10\n")
    Path("bad.csv").write_bytes(b'not,numbers\n"\xff,')
    con = iceblood.connect(init=False)
    cols = "header = false, columns = {'id': 'BIGINT', 'v': 'BIGINT'}, filename = true"
    for extra in ("", ", auto_detect = false", ", delim = ',', quote = '\"', escape = '\"'"):
        for files in ("'good.csv', 'bad.csv'", "'bad.csv', 'good.csv'"):
            ask(
                con,
                f"SELECT id, v FROM read_csv([{files}], {cols}{extra}) WHERE filename = 'good.csv'",
            )
    ask(con, f"SELECT id, v FROM read_csv(['good.csv', 'bad.csv'], {cols})")


def folder():
    from bench import auth, onelake
    from bench.config import ONELAKE_BLOB, ONELAKE_DFS, Config
    from bench.tpch.engines.iceblood_iceberg import connect

    cfg = Config.from_env()
    fs = onelake.file_system(cfg)
    base = f"{cfg.lakehouse_id}/Files/_bench_hive/repro_{uuid.uuid4().hex[:8]}"
    token = auth.onelake_token()
    try:
        for day, n in (("2026-01-01", 1), ("2026-01-02", 2)):
            body = f"{n},{n * 10}\n".encode()
            fs.get_file_client(f"{base}/flat/part-{n}.csv").upload_data(body, overwrite=True)
            fs.get_file_client(f"{base}/hive/dt={day}/part.csv").upload_data(body, overwrite=True)
        for name in ("flat", "flat/", "hive/dt=2026-01-01", "flat/part-1.csv", "nothing"):
            url = f"https://{ONELAKE_BLOB}/{cfg.workspace_id}/{base}/{name}"
            head = {"Authorization": f"Bearer {token}", "x-ms-version": "2023-11-03"}
            try:
                r = urllib.request.urlopen(urllib.request.Request(url, headers=head, method="HEAD"))
            except urllib.error.HTTPError as exc:
                r = exc
            keep = (
                "content-length",
                "content-type",
                "x-ms-meta-hdi_isfolder",
                "x-ms-resource-type",
            )
            print(
                "HEAD",
                name,
                r.status,
                {k.lower(): v for k, v in r.headers.items() if k.lower() in keep},
            )
        con = connect(token)
        con.execute("ATTACH ':memory:' AS lab")
        con.execute("USE lab")
        root = f"abfss://{cfg.workspace_id}@{ONELAKE_DFS}/{base}"
        for i, where in enumerate(("flat", "flat/", "flat/*.csv")):
            ask(
                con,
                f"CREATE TABLE f{i} (id BIGINT, v BIGINT) WITH (format = 'csv', location = '{root}/{where}')",
                root,
            )
            ask(con, f"SELECT * FROM f{i} ORDER BY id", root)
        for i, where in enumerate(("hive", "hive/", "hive/**/*.csv")):
            ask(
                con,
                f"CREATE TABLE h{i} (id BIGINT, v BIGINT, dt VARCHAR) PARTITIONED BY (dt) WITH (format = 'csv', location = '{root}/{where}')",
                root,
            )
            ask(con, f"SELECT * FROM h{i} ORDER BY id", root)
        cols = "header = false, columns = {'id': 'BIGINT', 'v': 'BIGINT'}"
        for where in ("flat", "flat/", "flat/*.csv", "hive/**/*.csv"):
            ask(con, f"SELECT * FROM read_csv('{root}/{where}', {cols}) ORDER BY id", root)
    finally:
        fs.get_directory_client(base).delete_directory()


def local_folder():
    for n in (1, 2):
        Path("flat").mkdir(exist_ok=True)
        Path(f"flat/part-{n}.csv").write_text(f"{n},{n * 10}\n")
    con = iceblood.connect(init=False)
    con.execute("ATTACH ':memory:' AS lab")
    con.execute("USE lab")
    root = Path("flat").resolve().as_posix()
    ask(
        con,
        f"CREATE TABLE f (id BIGINT, v BIGINT) WITH (format = 'csv', location = '{root}')",
        root,
    )
    ask(con, "SELECT * FROM f ORDER BY id")


def onelake_filter():
    """Good file first, five spoiled ones after it, as the Hive grid asks."""
    from bench import auth, onelake
    from bench.config import ONELAKE_DFS, Config
    from bench.tpch.engines.iceblood_iceberg import connect

    cfg = Config.from_env()
    fs = onelake.file_system(cfg)
    base = f"{cfg.lakehouse_id}/Files/_bench_hive/repro_{uuid.uuid4().hex[:8]}"
    root = f"abfss://{cfg.workspace_id}@{ONELAKE_DFS}/{base}"
    cols = "header = false, columns = {'id': 'BIGINT', 'v': 'BIGINT'}, filename = true"
    try:
        for kind, bad in (
            ("quote", b'not,numbers\n"\xff,'),
            ("text", b"not,numbers\n"),
            ("empty", b""),
        ):
            for i in range(6):
                body = f"{i},{i * 10}\n".encode() if i == 0 else bad
                fs.get_file_client(f"{base}/{kind}/{i}.csv").upload_data(body, overwrite=True)
            files = ", ".join(f"'{root}/{kind}/{i}.csv'" for i in range(6))
            print("\n#", kind)
            for _ in range(3):
                con = connect(auth.onelake_token())
                ask(
                    con,
                    f"SELECT id, v FROM read_csv([{files}], {cols}) WHERE filename = '{root}/{kind}/0.csv'",
                    root,
                )
            ask(con, f"SELECT id, v FROM read_csv([{files}], {cols})", root)
    finally:
        fs.get_directory_client(base).delete_directory()


def local_kinds():
    """The same on local files, and DuckDB's answers."""
    import duckdb

    cols = "header = false, columns = {'id': 'BIGINT', 'v': 'BIGINT'}, filename = true"
    Path("good.csv").write_text("1,10\n")
    for kind, bad in (
        ("quote", b'not,numbers\n"\xff,'),
        ("text", b"not,numbers\n"),
        ("three", b"1,2,3\n"),
    ):
        Path("bad.csv").write_bytes(bad)
        print("\n# local", kind)
        for name, con in (("iceblood", iceblood.connect(init=False)), ("duckdb", duckdb.connect())):
            print(name)
            ask(
                con,
                f"SELECT id, v FROM read_csv(['good.csv', 'bad.csv'], {cols}) WHERE filename = 'good.csv'",
            )
            ask(con, f"SELECT id, v FROM read_csv(['good.csv', 'bad.csv'], {cols})")


if sys.argv[1] == "filter":
    print("duckdb", version("duckdb"))
    local_kinds()
    onelake_filter()
    sys.exit()

filename_filter()
local_folder()
if sys.argv[1] == "onelake":
    folder()
