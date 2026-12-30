"""DuckDB reading raw CSVs in OneLake from a list of files, in SQL.

The CLI and the azure secret are the Delta grid's (delta_capability_duckdb.py). The symlink manifest
is asked of the glue extension's `hive_scan`, the only Hive reader DuckDB has
(duckdb/duckdb-aws-glue#37 asks for the manifest), and as Hive DDL.
"""

from __future__ import annotations

from hive_probe import HiveProbe, run, source

from bench import auth
from bench.capability.engines.duckdb_iceberg import connect, version
from bench.capability.hive import DAYS
from bench.config import azure_transport

OPTIONS = "header = false, columns = {'id': 'BIGINT', 'v': 'BIGINT'}, filename = true"


class DuckdbHive(HiveProbe):
    CLIENT, TITLE = "duckdb", "DuckDB"

    def start(self) -> str:
        self.conn = connect()
        self.conn.sql(f"""
            SET GLOBAL azure_transport_option_type = '{azure_transport()}';
            CREATE OR REPLACE SECRET onelake_storage (
                TYPE azure, PROVIDER access_token, ACCESS_TOKEN '{auth.onelake_token()}');
        """)
        return version()

    def execute(self, statement: str) -> list[tuple]:
        return self.conn.sql(statement).fetchall()

    def close(self) -> None:
        if getattr(self, "conn", None) is not None:
            self.conn.close()

    def csv(self, how: str, files: str, setup=()):
        return source(how, f"read_csv({files}, {OPTIONS})", setup, {"file": "filename"})

    def picked(self, fx, day) -> str:
        where = f" WHERE dt = '{day}'" if day else ""
        return f"(SELECT list(path) FROM read_parquet('{fx.log}'){where})"

    def list_plans(self, fx, leaves):
        files = ", ".join(f"'{fx.raw}/{leaf}'" for leaf in leaves)
        return [self.csv("read_csv over a list", f"[{files}]")]

    def calendar_plans(self, fx):
        plan = self.csv("date from filename", f"'{fx.folder}/*/*/*/*.csv'")
        plan.names["dt"] = "replace(substr(filename, -19, 10), '/', '-')"
        return [plan]

    def import_plans(self, fx, name):
        path = f"'{fx.uri}/{name}'"
        if name == "items.xml" and self.CLIENT == "duckdb":
            return [
                source(
                    "webbed community extension: read_xml",
                    f"read_xml({path}, record_element := 'item')",
                    ["INSTALL webbed FROM community", "LOAD webbed"],
                ),
                source(
                    "webbed community extension: read_text then parse_xml",
                    "parse_xml(getvariable('items_xml'), record_element := 'item')",
                    [
                        "LOAD webbed",
                        f"SET VARIABLE items_xml = (SELECT content FROM read_text({path}))",
                    ],
                ),
            ]
        if name == "statement.xlsx":
            return [
                source(
                    "Excel extension: read_xlsx",
                    f"read_xlsx({path}, range = 'A8:B10', header = true)",
                    ["INSTALL excel", "LOAD excel"] if self.CLIENT == "duckdb" else [],
                )
            ]
        if name == "lines.txt":
            return [
                source(
                    "workaround: slice raw lines",
                    f"read_csv({path}, header=false, columns={{'line':'VARCHAR'}}, delim='|')",
                    names={"id": "substr(line,1,3)", "v": "substr(line,4,4)"},
                )
            ]
        return super().import_plans(fx, name)

    def statement_plans(self, fx, day):
        where = f" WHERE dt = '{day}'" if day else ""
        lateral = (
            f"(SELECT path FROM read_parquet('{fx.log}'){where}) AS l, "
            f"LATERAL read_csv(l.path, {OPTIONS}) AS c"
        )
        return [
            self.csv("read_csv over a subquery", self.picked(fx, day)),
            source("LATERAL read_csv", lateral, names={"file": "filename"}),
        ]

    def session_plans(self, fx, day):
        var = self.unique("files")
        return [
            self.csv(
                "SET VARIABLE, then read_csv",
                f"getvariable('{var}')",
                [f"SET VARIABLE {var} = {self.picked(fx, day)}"],
            )
        ]

    def manifest_plans(self, fx):
        parts = ", ".join(f"{{dt: '{d}', location: '{fx.root}/dt={d}'}}" for d in DAYS)
        scan = (
            f"hive_scan('{fx.root}', schema := {{id: 'BIGINT', v: 'BIGINT', dt: 'VARCHAR'}}, "
            f"partition_keys := ['dt'], partitions := [{parts}], format := 'csv', "
            "input_format := 'symlink')"
        )
        glue = source("hive_scan", scan, ["INSTALL glue", "LOAD glue"])
        return [glue, *super().manifest_plans(fx)]

    def table_plans(self, fx, partitioned):
        """The glue extension's two spellings, in DuckDB's own catalog: there is no AWS here."""
        glue, hive = super().table_plans(fx, partitioned)
        glue.setup[:0] = ["INSTALL glue", "LOAD glue"]
        hive.setup[:0] = ["LOAD glue", "SET active_grammar_extensions = ['glue_hive_ddl']"]
        return [glue, hive]


if __name__ == "__main__":
    run(DuckdbHive)
