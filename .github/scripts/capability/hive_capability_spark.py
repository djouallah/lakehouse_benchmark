"""Spark reading raw CSVs in OneLake from a list of files, in SQL.

The session is the Delta grid's (bench/capability/engines/pyspark_delta.py) with Hive support on: a
symlink manifest table is a Hive table, so it needs the Hive catalog, here an embedded Derby one.

Spark SQL names a list of files as a brace glob in a `USING csv` view, as the dbt project does
(workload/macros/spark_read_csv.sql). The view resolves its files when it is created, which is why
the probes create it before they delete any.
"""

from __future__ import annotations

import tempfile

from hive_probe import HiveProbe, quote, run, source

from bench.capability.engines.pyspark_delta import PysparkDelta

FILE_NAMES = ("_metadata.file_path", "input_file_name()")


class SparkHive(HiveProbe):
    CLIENT, TITLE = "spark", "Spark"

    def start(self) -> str:
        scratch = tempfile.mkdtemp()
        self.engine = PysparkDelta(self.cfg)
        self.engine.setup(
            {
                "spark.sql.catalogImplementation": "hive",
                "spark.sql.warehouse.dir": f"{scratch}/warehouse",
                "spark.hadoop.javax.jdo.option.ConnectionURL": (
                    f"jdbc:derby:;databaseName={scratch}/metastore;create=true"
                ),
            }
        )
        self.spark = self.engine.session
        return self.spark.version

    def execute(self, statement: str) -> list[tuple]:
        return [tuple(row) for row in self.spark.sql(statement).collect()]

    def close(self) -> None:
        if getattr(self, "engine", None) is not None:
            self.engine.close()

    def view(self, name: str, fx, names: str) -> str:
        path = f"{fx.raw}/{{{names}}}"
        return (
            f"CREATE OR REPLACE TEMPORARY VIEW {name} (id BIGINT, v BIGINT) "
            f"USING csv OPTIONS (path '{path}', header 'false')"
        )

    def list_plans(self, fx, leaves):
        plans = []
        for expression in FILE_NAMES:
            name = self.unique("files")
            setup = [self.view(name, fx, ",".join(leaves))]
            plans.append(source(f"USING csv view, {expression}", name, setup, {"file": expression}))
        return plans

    def statement_plans(self, fx, day):
        where = f" WHERE dt = '{day}'" if day else ""
        paths = f"(SELECT collect_list(path) FROM parquet.`{fx.log}`{where})"
        return [
            source(
                "read_files over a subquery",
                f"read_files({paths}, format => 'csv', schema => 'id BIGINT, v BIGINT')",
            )
        ]

    def session_plans(self, fx, day):
        name, var = self.unique("files"), self.unique("ddl")
        where = f" WHERE dt = '{day}'" if day else ""
        before, after = (quote(part) for part in self.view(name, fx, "@@").split("@@"))
        names = "array_join(collect_list(element_at(split(path, '/'), -1)), ',')"
        return [
            source(
                "EXECUTE IMMEDIATE of a built view",
                name,
                [
                    f"DECLARE OR REPLACE VARIABLE {var} STRING",
                    f"SET VAR {var} = (SELECT concat({before}, {names}, {after}) "
                    f"FROM parquet.`{fx.log}`{where})",
                    f"EXECUTE IMMEDIATE {var}",
                ],
            )
        ]


if __name__ == "__main__":
    run(SparkHive)
