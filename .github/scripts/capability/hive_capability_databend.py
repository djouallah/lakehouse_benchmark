"""Databend reading raw CSVs in OneLake from a list of files, in SQL.

Through azblob with the environment credential, positional columns and `FILES => (...)`, as in the
ETL (bench/etl/engines/databend_iceberg.py). NOT the bench's image: since v1.2.970 a nightly refuses
an azblob location without an `account_key`, which OneLake does not have, and the setting that
allows the environment credential again is an open PR (databendlabs/databend#21604). So
hive_capability.yml runs an earlier nightly, through DATABEND_IMAGE.
"""

from __future__ import annotations

from hive_probe import HiveProbe, Plan, quote, run, source

from bench import databend
from bench.config import ONELAKE_BLOB

NAMES = {"id": "$1", "v": "$2", "file": "metadata$filename"}
FORMAT = "hive_csv"


class DatabendHive(HiveProbe):
    CLIENT, TITLE = "databend", "Databend"

    def start(self) -> str:
        databend.start()
        self.conn = databend.connect()
        self.execute(
            f"CREATE OR REPLACE FILE FORMAT {FORMAT} TYPE = CSV SKIP_HEADER = 0 "
            "FIELD_DELIMITER = ','"
        )
        return f"{databend.version(self.conn)} ({databend.IMAGE})"

    def execute(self, statement: str) -> list[tuple]:
        with self.conn.cursor() as cur:
            cur.execute(statement)
            return list(cur.fetchall())

    def close(self) -> None:
        if getattr(self, "conn", None) is not None:
            self.conn.close()

    def stage(self, folder: str, form: str, files: str = "") -> str:
        selection = f", FILES => {files}" if files else ""
        return (
            f"'azblob://{self.cfg.workspace_id}/{folder}/' "
            f"(CONNECTION => (ENDPOINT_URL = 'https://{ONELAKE_BLOB}'), "
            f"FILE_FORMAT => '{form}'{selection})"
        )

    def raw(self, fx, files: str) -> str:
        return self.stage(f"{fx.relative}/raw", FORMAT, files)

    def log(self, fx, day) -> str:
        where = f" WHERE dt = '{day}'" if day else ""
        return self.stage(fx.relative, "PARQUET", "('log.parquet')") + where

    def list_plans(self, fx, leaves):
        files = ", ".join(quote(leaf) for leaf in leaves)
        return [source("FILES list", self.raw(fx, f"({files})"), names=NAMES)]

    def calendar_plans(self, fx):
        path = self.stage(f"{fx.relative}/folder", FORMAT)
        dt = "replace(substr(metadata$filename,-19,10), '/', '-')"
        return [source("date from metadata$filename", path, names={**NAMES, "dt": dt})]

    def parquet_plans(self, fx, leaves):
        files = ", ".join(quote(leaf) for leaf in leaves)
        return [source("default", self.stage(fx.relative, "PARQUET", f"({files})"))]

    def import_plans(self, fx, name):
        if name == "lines.txt":
            return [
                source(
                    "workaround: slice lines",
                    self.stage(fx.relative, FORMAT, f"('{name}')"),
                    names={"id": "substr($1,1,3)", "v": "substr($1,4,4)"},
                )
            ]
        fmt = "XML" if name == "items.xml" else "XLSX"
        return [source(fmt, self.stage(fx.relative, fmt, f"('{name}')"), names=NAMES)]

    def statement_plans(self, fx, day):
        files = f"(SELECT split_part(path, '/', -1) FROM {self.log(fx, day)})"
        return [source("FILES over a subquery", self.raw(fx, files), names=NAMES)]

    def session_plans(self, fx, day):
        var = self.unique("stmt")
        names = "string_agg(concat('''', split_part(path, '/', -1), ''''), ', ')"

        def query(cols: str, where: str) -> list[str]:
            text = f"SELECT {cols} FROM {self.raw(fx, '(@@)')}{where}"
            before, after = (quote(part) for part in text.split("@@"))
            return [
                f"SET VARIABLE {var} = "
                f"(SELECT concat({before}, {names}, {after}) FROM {self.log(fx, day)})",
                f"EXECUTE IMMEDIATE ${var}",
            ]

        return [Plan("EXECUTE IMMEDIATE of a built query", query, names=NAMES)]


if __name__ == "__main__":
    run(DatabendHive)
