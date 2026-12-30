"""Polars reading raw CSVs in OneLake from a list of files, through its SQL.

`read_csv()` in SQL takes no credential: it finds the bearer in AZURE_STORAGE_TOKEN, as in the dbt
project (workload/macros/polars_read_csv.sql).
"""

from __future__ import annotations

import os

from hive_probe import HiveProbe, run, source

from bench import auth
from bench.polars_build import polars_version

OPTIONS = (
    "has_header => false, schema => {'id': 'BIGINT', 'v': 'BIGINT'}, "
    "include_file_paths => 'filename'"
)


class PolarsHive(HiveProbe):
    CLIENT, TITLE = "polars", "Polars"

    def start(self) -> str:
        os.environ["AZURE_STORAGE_TOKEN"] = auth.onelake_token()
        os.environ.setdefault("POLARS_MAX_THREADS", "4")
        import polars as pl

        self.ctx = pl.SQLContext()
        return polars_version()

    def execute(self, statement: str) -> list[tuple]:
        return self.ctx.execute(statement).lazy().collect().rows()

    def csv(self, how: str, files: str, setup=()):
        return source(how, f"read_csv({files}, {OPTIONS})", setup, {"file": "filename"})

    def picked(self, fx, day) -> str:
        where = f" WHERE dt = '{day}'" if day else ""
        return f"(SELECT ARRAY_AGG(path) FROM read_parquet('{fx.log}'){where})"

    def list_plans(self, fx, leaves):
        files = ", ".join(f"'{fx.raw}/{leaf}'" for leaf in leaves)
        return [self.csv("read_csv over a list", f"[{files}]")]

    def calendar_plans(self, fx):
        plan = self.csv("date from filename", f"'{fx.folder}/*/*/*/*.csv'")
        plan.names["dt"] = "replace(substr(filename, length(filename)-18, 10), '/', '-')"
        return [plan]

    def import_plans(self, fx, name):
        if name != "lines.txt":
            return super().import_plans(fx, name)
        return [
            source(
                "workaround: slice raw lines",
                f"read_csv('{fx.uri}/{name}', has_header => false, schema => {{'line':'VARCHAR'}})",
                names={"id": "substr(line,1,3)", "v": "substr(line,4,4)"},
            )
        ]

    def statement_plans(self, fx, day):
        return [self.csv("read_csv over a subquery", self.picked(fx, day))]

    def session_plans(self, fx, day):
        var = self.unique("files")
        return [
            self.csv(
                "SET VARIABLE, then read_csv",
                f"getvariable('{var}')",
                [f"SET VARIABLE {var} = {self.picked(fx, day)}"],
            )
        ]


if __name__ == "__main__":
    run(PolarsHive)
