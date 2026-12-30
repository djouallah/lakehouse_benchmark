# Published results

The [dashboard](https://djouallah.github.io/lakehouse_benchmark/) reads [docs/data](../docs/data), not these raw JSON files.

- **Run history:** `tpch/`, `tpcds/` and `etl/` store one JSON file per published run. The corresponding `*_results.csv` files contain individual phases and queries. TPC-H scales other than SF100 were retired on 2026-11-07 and remain in Git history.
- **Run ID snapshots:** `workload/`, `maintenance/`, `dbt_features/` and `interop/` store JSON by workflow run ID. The site uses a separate JSON file per dataset, not one file per run.
- **Current probe readings:** `capability/` (Iceberg), `delta/`, `hive/` and `parquet/` (files for Power BI) store one file per client. A [partial publish](../.github/scripts/capability/merge_readings.py) updates selected probes without discarding unrelated readings. Use Git history for previous versions.

The [read comparison](../docs/index.html#read) uses the latest published attempt per engine and suite at SF100, not the last successful one. It sums cold query durations only when every expected query has one valid timing. Setup and warm runs are excluded. A partial count records successful queries, not the position of the failure: queries can run out of order.

OSSIE, SQL probes, query plans and bug reports are published directly under [docs/data](../docs/data).
