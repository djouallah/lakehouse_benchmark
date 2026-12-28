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
        # By default a missing file in a glob is skipped, and a deleted file would prove nothing.
        self.conn.query("SET http_skip_not_found_url_for_globs = 0")
        self.conn.query("SET http_max_tries = 2")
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
        return [self.csv("url over a brace list", f"'{fx.https}/raw/{{{','.join(leaves)}}}'")]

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


if __name__ == "__main__":
    run(ChdbHive)
