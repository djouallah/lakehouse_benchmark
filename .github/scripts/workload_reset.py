"""Drop every table the workload legs wrote, so they all start from empty. ONE-OFF, on request.

`python workload_reset.py` -- the `reset` job of workload.yml, only when dispatched with
reset=true, never on the schedule: after a reset every leg starts from empty over the same
landing. It is not a
full refresh and nothing passes --full-refresh: the runs after it are ordinary incremental runs,
merges included. The landing zone (Files/dbt) is untouched. The Iceberg legs only: the Delta
legs' tables (duckrun, polars_delta) are folders under Tables/, outside the catalog.

RESET_TABLES (workload.yml's reset_tables), e.g. "duckdb.fct_summary": only those tables, as
engine.table. A dropped model is rebuilt from the facts on its engine's next run (2026-10-23:
fct_summary on DuckDB, to recompute every row with decimal_18_4's rounding). Empty: every table.
"""

from __future__ import annotations

import os

from bench import auth, scrub
from bench.workload.config import ICEBERG_ENGINES as ENGINES
from bench.workload.config import WorkloadConfig

LAYERS = ("landing", "mart")

DELTA_LEG = "polars_delta"


def drop_delta_leg(cfg: WorkloadConfig) -> None:
    """Delete the polars_delta leg's schema folders under Tables/ (outside the catalog)."""
    from bench import onelake

    fs = onelake.file_system(cfg)
    for layer in LAYERS:
        path = f"{cfg.lakehouse_id}/Tables/dbt_{DELTA_LEG}_{layer}"
        try:
            fs.get_directory_client(path).delete_directory()
        except Exception as exc:  # noqa: BLE001 - absent folder is fine
            scrub.safe_print(f"  {path}: {scrub.scrub_exc(exc, 160)}")
        else:
            scrub.safe_print(f"  deleted {path}")


if __name__ == "__main__":
    cfg = WorkloadConfig.from_env()
    wanted = {t.strip().lower() for t in os.environ.get("RESET_TABLES", "").split(",") if t.strip()}
    # "polars_delta.*" (any polars_delta.<x>) drops the whole Delta leg; handled apart from the
    # Iceberg tables, and when it is the only entry nothing in the catalog is touched.
    delta = {t for t in wanted if t.split(".")[0] == DELTA_LEG}
    if delta:
        drop_delta_leg(cfg)
        if wanted == delta:
            raise SystemExit(0)
    catalog = auth.catalog(cfg)
    existing = {ns[0] for ns in catalog.list_namespaces()}
    only = wanted - delta
    unknown = {t for t in only if t.split(".")[0] not in ENGINES or "." not in t}
    if unknown:
        raise SystemExit(f"RESET_TABLES: not engine.table: {sorted(unknown)}")
    for engine in ENGINES:
        for layer in LAYERS:
            namespace = f"dbt_{engine}_{layer}"
            if namespace not in existing:
                continue
            for identifier in catalog.list_tables(namespace):
                name = ".".join(identifier)
                if only and f"{engine}.{identifier[-1].lower()}" not in only:
                    continue
                try:
                    catalog.purge_table(identifier)
                except Exception as exc:  # noqa: BLE001 - purge needs more than drop
                    scrub.safe_print(f"  purge refused ({scrub.scrub_exc(exc, 160)}); dropping")
                    catalog.drop_table(identifier)
                scrub.safe_print(f"  dropped {name}")
