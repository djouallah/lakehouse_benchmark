"""Daft against the OneLake Iceberg REST catalog, via pyiceberg.

Takes the same route Polars does: pyiceberg resolves the catalog and the manifest, then Daft
opens the parquet itself with its own credential. The two credential paths are separate here,
exactly as they are for Polars -- `auth.catalog()` signs the REST calls, and the IOConfig below
signs the blob reads.

Daft's AzureConfig takes a plain `bearer_token`, and `use_fabric_endpoint=True` is its OneLake
flag -- no vending, no SAS, no service principal. `storage_account="onelake"` matches OneLake's
`abfss://<workspace-guid>@onelake.dfs.fabric.microsoft.com/<lakehouse-guid>/...` paths.
"""

from __future__ import annotations

from bench import auth, scrub
from bench.config import Config
from bench.tpch.engines.base import restart_on_fresh_token


class DaftIceberg:
    name = "daft_iceberg"

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._sess = None
        self._expires = float("inf")

    @property
    def version(self) -> str:
        from importlib.metadata import version

        return version("daft")

    def setup(self) -> None:
        import daft
        from daft import Session
        from daft.io import AzureConfig, IOConfig

        token = auth.onelake_token()
        self._expires = auth.token_expires_on()
        io_config = IOConfig(
            azure=AzureConfig(
                storage_account="onelake",
                bearer_token=token,
                use_fabric_endpoint=True,
            )
        )
        catalog = auth.catalog(self.cfg)

        # Registered under the full dotted name; `daft_iceberg` uses the `quoted` identifier style
        # in bench/tpch/queries.py because Daft rejects backticks and uses double quotes.
        self._sess = Session()
        for table in self.cfg.TABLES:
            self._sess.create_temp_table(
                f"{self.cfg.schema}.{table}",
                daft.read_iceberg(
                    catalog.load_table(f"{self.cfg.schema}.{table}"),
                    io_config=io_config,
                ),
            )
        scrub.safe_print(f"  daft {self.version} registered {len(self.cfg.TABLES)} tables")

    def execute(self, sql: str) -> int:
        """Run and count.

        `.collect()` IS the measurement -- Daft is lazy, so without it the timer would measure
        plan construction. `count_rows()` on the collected frame then reads the materialized
        partitions rather than planning a second query.
        """
        return self._sess.sql(sql).collect().count_rows()

    def refresh(self) -> None:
        """Re-register on a fresh token: each read holds it in its IOConfig."""
        restart_on_fresh_token(self, self._expires)

    def close(self) -> None:
        self._sess = None
