"""Spark reading raw CSVs in OneLake from a list of files, in SQL.

The session is the Delta grid's (bench/capability/engines/pyspark_delta.py) with Hive support on: a
symlink manifest table is a Hive table, so it needs the Hive catalog, here an embedded Derby one.

Spark SQL names a list of files as a brace glob in a `USING csv` view, as the dbt project does
(workload/macros/spark_read_csv.sql). The view resolves its files when it is created, which is why
the probes create it before they delete any.

IGNOREEMPTYSPLITS IS OFF, or a partitioned symlink table returns no row and no error (run
52284260174). Hive's SymlinkTextInputFormat reports splits of length 0 and Spark drops empty splits.
Spark's own fix (SPARK-40815) replaces the format for the table, but HadoopTableReader reads a
partition with the format the partition recorded, which is Hive's.
"""

from __future__ import annotations

import tempfile

from hive_probe import HiveProbe, quote, run, source

from bench.capability.engines.pyspark_delta import PysparkDelta

INPUT_FILE = {"file": "input_file_name()"}


class SparkHive(HiveProbe):
    CLIENT, TITLE = "spark", "Spark"
    # Spark and Hive read a bad number as NULL.
    SPOIL = "delete"
    # For a table over a folder, where a deleted file is no error: a bad number fails the read.
    CSV = "header 'false', mode 'FAILFAST'"

    def start(self) -> str:
        scratch = tempfile.mkdtemp()
        self.engine = PysparkDelta(self.cfg)
        self.engine.setup(
            {
                "spark.sql.catalogImplementation": "hive",
                "spark.hadoopRDD.ignoreEmptySplits": "false",
                # A view keeps the files it resolved when created, _metadata view included.
                "spark.sql.legacy.storeAnalyzedPlanForView": "true",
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
        names = ",".join(leaves)
        typed, plain = self.unique("files"), self.unique("files")
        # A `USING csv` view has no _metadata column, a query on the files does.
        query = (
            f"CREATE OR REPLACE TEMPORARY VIEW {plain} AS SELECT _c0 AS id, _c1 AS v, "
            f"_metadata.file_path AS file FROM csv.`{fx.raw}/{{{names}}}`"
        )
        return [
            source("USING csv view", typed, [self.view(typed, fx, names)], INPUT_FILE),
            source("query on csv files, _metadata.file_path", plain, [query]),
        ]

    def calendar_plans(self, fx):
        view = self.unique("dates")
        path = f"{fx.folder}/*/*/*/*.csv"
        return [
            source(
                "date from input_file_name()",
                view,
                [
                    f"CREATE TEMP VIEW {view} (id BIGINT, v BIGINT) "
                    f"USING csv OPTIONS (path '{path}', {self.CSV})"
                ],
                {"dt": "replace(substr(input_file_name(), -19, 10), '/', '-')"},
            )
        ]

    def parquet_plans(self, fx, leaves):
        # SQL's path option takes one Hadoop glob, not the DataFrame reader's list of paths.
        path = f"{fx.uri}/{{{','.join(leaves)}}}"
        view = self.unique("optional")
        ddl = (
            f"CREATE TEMP VIEW {view} USING parquet "
            f"OPTIONS (path '{path}', ignoreMissingFiles 'true')"
        )
        return [
            source("default with brace glob", f"parquet.`{path}`"),
            source("brace glob with ignoreMissingFiles", view, [ddl]),
        ]

    def import_plans(self, fx, name):
        path = f"{fx.uri}/{name}"
        if name == "lines.txt":
            return [
                source(
                    "workaround: slice text",
                    f"text.`{path}`",
                    names={"id": "substr(value,1,3)", "v": "substr(value,4,4)"},
                )
            ]
        view = self.unique("records")
        fmt = "xml" if name == "items.xml" else "excel"
        opts = "rowTag 'item'" if fmt == "xml" else "dataAddress 'A8', header 'true'"
        ddl = f"CREATE TEMP VIEW {view} USING {fmt} OPTIONS (path '{path}', {opts})"
        return [source(f"USING {fmt}", view, [ddl])]

    def table_plans(self, fx, partitioned):
        plain, repaired = self.unique("folder"), self.unique("folder")

        def create(name: str) -> str:
            return (
                f"CREATE TABLE {name} (id BIGINT, v BIGINT{', dt STRING' if partitioned else ''}) "
                f"USING csv OPTIONS ({self.CSV}) "
                f"{'PARTITIONED BY (dt) ' if partitioned else ''}LOCATION '{fx.folder}'"
            )

        plans = [source("CREATE TABLE ... USING csv LOCATION", plain, [create(plain)])]
        if partitioned:
            repair = [create(repaired), f"MSCK REPAIR TABLE {repaired}"]
            plans.append(source("USING csv LOCATION, then MSCK REPAIR TABLE", repaired, repair))
        return [*plans, *super().table_plans(fx, partitioned)[1:]]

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
