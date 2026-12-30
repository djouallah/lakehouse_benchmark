"""chDB reading raw CSVs in OneLake from a list of files, in SQL.

Through `url()` with the bearer in a header, as in the ETL (bench/etl/engines/chdb_iceberg.py says
why not azureBlobStorage). A list of files is a brace glob over the folder's URL.
"""

from __future__ import annotations

import json

from hive_probe import HiveProbe, run, source

from bench import auth


class ChdbHive(HiveProbe):
    CLIENT, TITLE = "chdb", "chDB"

    def start(self) -> str:
        import chdb
        from chdb import session

        self.conn = session.Session()
        self.headers = f"headers('Authorization'='Bearer {auth.onelake_token()}')"
        return chdb.__version__

    def execute(self, statement: str) -> list[tuple]:
        text = str(self.conn.query(statement, "JSONCompactEachRow"))
        return [tuple(json.loads(line)) for line in text.splitlines() if line.strip()]

    def close(self) -> None:
        if getattr(self, "conn", None) is not None:
            self.conn.close()

    def csv(self, how: str, address: str, setup=()):
        text = f"url({address}, 'CSV', 'id Int64, v Int64', {self.headers})"
        return source(how, text, setup, {"file": "_file"})

    def picked(self, fx, day) -> str:
        """The brace glob over the log's files, built by a scalar subquery."""
        where = f" WHERE dt = '{day}'" if day else ""
        names = "arrayStringConcat(groupArray(splitByChar('/', assumeNotNull(path))[-1]), ',')"
        log = f"url('{fx.https}/log.parquet', 'Parquet', 'path String, dt String', {self.headers})"
        return f"(SELECT concat('{fx.https}/raw/{{', {names}, '}}') FROM {log}{where})"

    def list_plans(self, fx, leaves):
        # Braces around one name are not a list: they stay in the URL.
        names = leaves[0] if len(leaves) == 1 else f"{{{','.join(leaves)}}}"
        return [self.csv("url over a brace list", f"'{fx.https}/raw/{names}'")]

    def calendar_plans(self, fx):
        plan = self.csv("date from _path", f"'{fx.https}/folder/*/*/*/*.csv'")
        plan.setup.append("SET allow_url_wildcard_from_index_pages = 1")
        plan.names["dt"] = "replaceAll(substring(_path,-19,10), '/', '-')"
        return [plan]

    def parquet_plans(self, fx, leaves):
        path = f"{fx.https}/{{{','.join(leaves)}}}"
        table = f"url('{path}', 'Parquet', 'id Int64, v Int64', {self.headers})"
        setup = ["SET allow_url_wildcard_from_index_pages = 1"] if "*" in path else []
        return [
            source("default", table, setup),
            source(
                "skip 404",
                f"(SELECT * FROM {table} SETTINGS http_skip_not_found_url_for_globs = 1)",
                setup,
            ),
        ]

    def import_plans(self, fx, name):
        path = f"{fx.https}/{name}"
        if name == "lines.txt":
            return [
                source(
                    "workaround: slice lines",
                    f"url('{path}', 'LineAsString', 'line String', {self.headers})",
                    names={"id": "substring(line,1,3)", "v": "substring(line,4,4)"},
                )
            ]
        fmt = "XML" if name == "items.xml" else "XLSX"
        return [source(fmt, f"url('{path}', '{fmt}', 'id Int64, v Int64', {self.headers})")]

    def statement_plans(self, fx, day):
        return [self.csv("url over a subquery", self.picked(fx, day))]

    def session_plans(self, fx, day):
        name = self.unique("files")
        return [
            self.csv(
                "SET a query parameter, then url",
                f"{{{name}:String}}",
                [f"SET param_{name} = {self.picked(fx, day)}"],
            )
        ]

    def table_plans(self, fx, partitioned):
        """ClickHouse's table over files is an engine. URL is the only one that takes the bearer."""
        name = self.unique("folder")
        files = f"{fx.https}/folder/{'dt=*/' if partitioned else ''}*.csv"
        columns = "id Int64, v Int64" + (", dt String" if partitioned else "")
        engine = f"ENGINE = URL('{files}', 'CSV', {self.headers})"
        # Experimental in ClickHouse: a * in a URL is resolved from the server's index page.
        listing = "SET allow_url_wildcard_from_index_pages = 1"
        own = source("ENGINE = URL", name, [listing, f"CREATE TABLE {name} ({columns}) {engine}"])
        return [own, *super().table_plans(fx, partitioned)]


if __name__ == "__main__":
    run(ChdbHive)
