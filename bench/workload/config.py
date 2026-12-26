"""Run configuration for the dbt workload test.

`WorkloadConfig` IS a `bench.config.Config`, so the Gluten session from bench/tpch
(`PysparkGlutenIceberg.setup()`) takes it unchanged. `sf` is unused by dbt; it stays at the
Config default and only sizes Spark's initial shuffle partitions there.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from bench.config import ICEBERG_ENDPOINT, ONELAKE_BLOB, Config

# The dbt targets, in run order. Same names as workload/profiles.yml and the model trees under
# workload/models/aemo/, except the legs that share a tree: gluten and sail the `spark` one,
# duckrun and Iceblood the `duckdb` one, polars_delta the `polars` one.
ENGINES = ("duckdb", "polars", "gluten", "sail", "duckrun", "polars_delta", "iceblood")

# The legs that write Delta, not Iceberg: their tables are folders under the lakehouse's Tables/,
# outside the Iceberg REST catalog, so the catalog-side jobs (reset, table maintenance and its
# daily dbt tests) leave them out. duckrun compacts and vacuums on its own writes.
DELTA_ENGINES = ("duckrun", "polars_delta")
ICEBERG_ENGINES = tuple(e for e in ENGINES if e not in DELTA_ENGINES)

# bench's engine id for each target, so labels and colours match the rest of the page once it is
# shown there.
BENCH_ENGINE = {
    "duckdb": "duckdb_iceberg",
    "iceblood": "iceblood_iceberg",
    "polars": "polars_iceberg",
    "gluten": "pyspark_gluten_iceberg",
    "sail": "lakesail_iceberg",
    "duckrun": "duckrun",
    "polars_delta": "polars_delta",
}


# The landing zone, inside bench's lakehouse. Its own folder: the ETL's Files/csv holds only the
# daily CSVs, flat, while this project reads csv_raw/{daily,scada_today,price_today,duid} plus the
# archive-log parquet download_aemo.py keeps beside them.
FILES_DIR = "Files/dbt"

DEFAULT_PROCESS_LIMIT = 50


@dataclass(frozen=True)
class WorkloadConfig(Config):
    # The Sail leg joins sort-merge. On hash joins the runner died in fct_scada's merge, twice:
    # run 39690698607 (Sail 0.7.1) and run 44668064334 (main cc69bf3b10, exit 143 after 72 s),
    # the night hash joins went to every scale for TPC-DS. fct_scada is past 380M rows.
    SORT_MERGE_JOINS = True

    @property
    def files_relative(self) -> str:
        """The landing root relative to the workspace filesystem client."""
        return f"{self.lakehouse_id}/{FILES_DIR}"

    @property
    def files_abfss(self) -> str:
        """The landing root as every engine reads it: dbt's FILES_PATH."""
        return f"{self.base_path}/{FILES_DIR}"

    @property
    def tables_abfss(self) -> str:
        """The lakehouse's Tables/, where the Delta legs write <schema>/<model>."""
        return f"{self.base_path}/Tables"

    @property
    def estimated_gib(self) -> float:
        """What an engine sizes its memory against (bench's Sail engine, the sail leg: zstd spill
        files past half its 10 GiB pool). Not an SF: the workload's tables only grow -- fct_scada
        is past 380M rows -- so this says "bigger than memory"."""
        return 64.0

    @property
    def schema(self) -> str:
        """Not one namespace: workload/macros/generate_schema_name.sql names dbt_<engine>_*."""
        return f"dbt_{self.engine or 'duckdb'}_mart"

    def dbt_env(self, token: str) -> dict[str, str]:
        """What workload/profiles.yml and the models read, besides process_limit."""
        env = {
            "ONELAKE_TOKEN": token,
            "ONELAKE_ENDPOINT": ICEBERG_ENDPOINT,
            "WAREHOUSE_PATH": self.warehouse,
            "FILES_PATH": self.files_abfss,
            # dbt-polars' storage catalog over the same root (profiles.yml `landing`).
            "FILES_CONTAINER": self.workspace_id,
            "FILES_PREFIX": self.files_relative,
            # duckrun's root_path. polars_delta's Fabric catalog takes the workspace and lakehouse
            # ids, FABRIC_WORKSPACE_ID / FABRIC_LAKEHOUSE_ID, from the job's environment.
            "ONELAKE_TABLES_PATH": self.tables_abfss,
        }
        if self.engine == "iceblood":
            env.update(
                AZURE_STORAGE_TOKEN=token,
                AZURE_STORAGE_ACCOUNT="onelake",
                AZURE_STORAGE_ENDPOINT=f"https://{ONELAKE_BLOB}",
            )
        return env

    @classmethod
    def from_env(cls) -> WorkloadConfig:
        return cls(
            workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
            lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
            sf=10,
            engine=os.environ.get("BENCH_ENGINE", ""),
            run_id=os.environ.get("GITHUB_RUN_ID", "local"),
            run_url=os.environ.get("BENCH_RUN_URL", ""),
            git_sha=os.environ.get("GITHUB_SHA", "")[:7],
        )
