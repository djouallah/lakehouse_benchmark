# Running it yourself

Written for whoever replicates the benchmark, human or agent: every step is a setting or a
`gh` command, and every failure has a known signature.

You need a Microsoft Fabric workspace you own and a GitHub account. The end state is a public fork
that generates TPC-H and TPC-DS data into your lakehouse, lands the ETL CSVs there, and benchmarks
each engine against it from GitHub-hosted runners, with no secret that can leak.

## 1. Fork it, public, with Actions on

- **Public is required.** 4 vCPU / 16 GB runners are for public repos only. A private fork
  gets 2 vCPU / 7 GB, and SF=10 is OOM-killed.
- **Actions are off on a new fork.** Enable them in the fork's Actions tab.
- **The fork inherits the owner's `results/` and `docs/`.** The results page shows the latest
  published run per engine and scale. Your first published run replaces the owner's for that cell.

## 2. Azure and Fabric setup

1. **Entra app.** Entra ID → App registrations → New. No client secret, no API permissions.
   Record the client ID and tenant ID.
2. **Federated credential.** App → Certificates & secrets → Federated credentials → Add. Scenario
   *GitHub Actions deploying Azure resources*, entity *Branch*, branch `main`. The subject is
   `repo:<you>/<fork-name>:ref:refs/heads/main`, and the audience stays at the default
   `api://AzureADTokenExchange`. Only runs dispatched from `main` can authenticate.
3. **Tenant settings** (needs a Fabric admin):
   - *Service principals can use Fabric APIs*: on, scoped to a group that contains the app.
   - *Users can access data stored in OneLake with apps external to Fabric*: on.
   - *Use short-lived user-delegated SAS tokens*: on. This is the default.
4. **Workspace setting.** *Authenticate with OneLake user-delegated SAS tokens*: on. It is **off by
   default**. The Gluten engine reads through Velox, which cannot use an Entra token, so it mints a
   1-hour user-delegation SAS at runtime (`onelake_sas()` in
   [`pyspark_gluten_iceberg.py`](bench/tpch/engines/pyspark_gluten_iceberg.py)). Nothing is stored.
5. **Workspace role: Contributor.** Viewer is not enough, because runs create namespaces, tables
   and snapshots:
   - `CH{sf:04d}` and `DS{sf:04d}` for TPC-H and TPC-DS
   - `Files/csv` plus `T10`/`T100`/`T1000` for the ETL
   - `_bench_probe` for the auth smoke test
   - `_bench_interop` for the interop tables, and `dbtf_<engine>` for the dbt features project
   - `_bench_parquet` for the files graded for Power BI, emptied after each run
   - `_bench_capability` for the Iceberg support probes
     (`capability.yml`, `clients=spark` or `duckdb`, `probes=read_geography`, `publish=false`
     runs only the opt-in Iceberg v3 geography preflight. It creates and purges a dedicated
     table, checking the catalog metadata and native values. This is not a reader score.)
   - `_bench_delta_fixtures` for shared Delta reads. Run the Spark client of
     `delta_capability.yml` with `probes=read_geography` first to seed `spark_geography_v1`.
     Spark enables `spark.databricks.delta.geo.preview.enabled` for this probe only. The log
     must declare `geospatial` and spherical CRS84 geography. A reader must expose native
     GEOGRAPHY and preserve both longitude/latitude points and the null. WKB is used to
     compare values only after checking the type; a binary column does not pass.
   - `Files/_bench_hive` for the Hive and raw file probes, purged after each run
     (DuckDB's XML probe loads the [webbed community extension](https://duckdb.org/community_extensions/extensions/webbed);
     the workbook probe loads the Excel extension)
   - `candidate` for the candidate engine
6. **Lakehouse with schemas.** Create it with *Lakehouse schemas* enabled. The option cannot be
   turned on later. The CH and T names match the Fabric notebooks this was ported from, so a
   notebook can share the data.

## 3. Secrets

`AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `FABRIC_WORKSPACE_ID` and `FABRIC_LAKEHOUSE_ID` (both GUIDs).
One optional variable: `TPCH_SF`, the scale `auth_smoke.yml` probes (10 if unset). OneLake refuses account keys, and any token minted at runtime is scrubbed
from logs. `publish` also refuses to commit anything JWT-shaped (`leak_check` in
[`bench/report.py`](bench/report.py)).

## 4. Run order

Each step fails cheaply and points at one of the settings above. All workflows run on
`ubuntu-latest`. `tpcds.yml`, `tpch.yml`, `etl.yml`, `candidate_engine.yml`, `capability.yml` and
`plans.yml` share the concurrency group `onelake`, so a second dispatch queues and never runs
alongside the first. In the three benchmarks `publish` defaults to **true** and commits results to
`main`, so pass `-f publish=false` for trial runs. `capability.yml`'s `publish` defaults to **false**:
a run is a check unless it is ticked.

```bash
gh workflow run smoke.yml -f catalog=false                     # dialect only: SF=1 local parquet, no Azure
gh workflow run auth_smoke.yml                                 # credential chain; probe 5 SKIPs on an empty lakehouse
gh workflow run tpcds.yml -f sf=1 -f publish=false             # creates DS0001
gh workflow run smoke.yml                                      # catalog phase needs DS0001
gh workflow run tpcds.yml -f sf=10                             # default sf is 60; docs are built at 100
gh workflow run tpch.yml                                       # SF=100 only; creates CH0100
gh workflow run etl.yml -f files=10 -f publish=false           # lands Files/csv (idempotent)
gh workflow run etl.yml -f files=1000                          # ETL headline
gh workflow run candidate_engine.yml -f candidate=databend     # needs CH0010 and Files/csv
gh workflow run candidate_engine.yml -f candidate=iceblood     # same gates, Python wheel (no image)
gh workflow run smoke.yml -f engines=iceblood_iceberg
gh workflow run etl.yml -f engines=iceblood_iceberg -f files=10
gh workflow run tpcds.yml -f engines=iceblood_iceberg -f sf=10
gh workflow run capability.yml -f clients=iceblood -f publish=true
gh workflow run iceblood_delta.yml  # read-only Delta diagnostic, not a writer score
gh workflow run workload.yml -f engines=iceblood -f process_limit=360 -f publish=true
```

| Workflow | Inputs (default) |
|---|---|
| `tpcds.yml` | `sf` 1/10/30/60/100 (60), `engines` (6, no chdb), `regenerate` (false), `publish` |
| `tpch.yml` | `sf` 100 (100), `engines` (all 8), `publish` |
| `etl.yml` | `files` 10/100/1000 (100), `engines` (9, includes daft and pandas, both ETL only), `publish` |
| `smoke.yml` | `engines`, `catalog` (true), `queries` (e.g. `3,72`); TPC-DS only |
| `candidate_engine.yml` | `candidate`, `image`, `sf` (10) |
| `capability.yml` (iceberg support) | `clients` spark/polars/duckdb/sail/chdb/databend/pyiceberg/duckdb_isolation (all), `keep` (false), `probes` (all), `publish` (false) |
| `hive_capability.yml` (hive support) | `clients` spark/duckdb/polars/sail/chdb/databend/iceblood (all), `keep` (false), `probes` (all), `publish` (false). CSV tables, manifests and file lists. For just the raw file checks use `probes=calendar_date,calendar_prune,parquet_missing,parquet_glob,read_xml,read_fixed,read_excel` |
| `interop.yml` | `clients` (all 8), `publish` (false; needs all 8). Every client writes, every client reads it back |
| `parquet_layout.yml` | `clients` (all 7 engines), `publish` (false). Do an engine's Iceberg files suit Power BI, by default and at its best settings. Needs `DS0010`. [Results and recipes](LEARNING.md#parquet-for-power-bi-every-writers-defaults-and-its-best-settings) |
| `dbt_features.yml` | `engines` (all 5), `publish` (false). Snapshots, microbatch and `on_schema_change` per dbt adapter |
| `auth_smoke.yml` | none |
| `sql_probes.yml` | `engines` (all 5), `publish` (false; needs all 5). What each engine's SQL can express on OneLake ([`SQL_LEARNING.md`](SQL_LEARNING.md)), in its own `sqlprobe_<engine>_*` namespaces |
| `sqlbi.yml` | `publish` (false). Runs [OSSIE](https://djouallah.github.io/dax-sql/#benchmark) on one runner with DuckDB, Iceblood, Polars, LakeSail and Spark with Gluten/Velox. Set `SQLBI_WORKSPACE_ID` and `SQLBI_LAKEHOUSE` (display name) to the existing Contoso V2 10M lakehouse. The OIDC identity needs read access to `daxconf.sqlbi_10m_iceberg_*`. No upload or table writes. |
| `tmp_polars_main.yml` | `ref` (main). Builds the Polars main wheels the `requirements/*polars*.txt` files pin, until a release has that Iceberg work; also for repros and upstream issues |

`tpch.yml` and `tpcds.yml` run every engine on ONE runner, one after another
([`bench-engine`](.github/actions/bench-engine/action.yml)), because hosted runners differ in region and CPU.
Plain Spark is in neither: at SF=100 it alone took 3.8 hours of TPC-DS, and Gluten is Spark.
A comparison holds only between engines of the same run: `machine` in the CSV is the same for
two engines that shared one. A run of one engine lands on another machine.

`prepare` generates a namespace once and later runs reuse it. `ci.yml` (ruff check, ruff format
and pytest) runs on every push; the smoke test's `sql` phase runs on a push that touches `bench/`,
`sql/`, `requirements/` or the smoke scripts. TPC-H runs at SF=100 only
(`tpch.yml`); its other scales were retired on 2026-11-07 and their results are in git history. `candidate_engine.yml` and
`auth_smoke.yml` read the TPC-H tables already in the lakehouse (`CH0010`).

## What to run after a version bump

Every Iceblood leg (Complex read, the dbt workload, ETL and the Iceberg, Hive, Delta and SQL grids) runs
the latest stable release via [`requirements/iceblood.txt`](requirements/iceblood.txt). Keep the dbt
adapter version separate.
Go back to a main wheel only when a grid needs a fix no release has. Use the Linux x86_64 wheel from
Iceblood's CI if it built the exact commit. If Linux was skipped, dispatch
[`iceblood_main_wheel.yml`](.github/workflows/iceblood_main_wheel.yml) with the full upstream SHA.
Copy the verified wheel to an `iceblood-main-<shortsha>` prerelease here and pin that URL in the
requirements files of the legs that need it; results are then labelled `main <shortsha>`.

By default, run only what can move the needle: a new Iceberg or Delta feature, or a scale the engine
could not finish. Do not rerun a benchmark for speed unless performance is explicitly asked for.

- **Iceberg or Delta support** (`capability.yml`, `delta_capability.yml`): run the bumped engine's
  grid and publish it. If the release adds a feature behind a new setting or syntax, update the
  probe first, or the grid keeps saying no.
- **Hive support** (`hive_capability.yml`): run only the bumped client and check the relevant probe
  outcomes in the artifact before publishing.
- **Files for Power BI** (`parquet_layout.yml`): run the bumped engine if its Parquet or Iceberg writer changed.
  If it gained a setting, add it to `RECIPES` first.
- **TPC-DS** (`tpcds.yml`): run only a scale the engine currently fails, and only when something in
  the new version or the bench's settings could fix that failure. The last error is in
  `docs/data/tpcds_results.csv`. Use `publish=false` until it passes 99/99.
- **ETL** (`etl.yml`): run only if the engine fails it today.
- If the blocking issue is still open and nothing else changed, skip the run and say so.

## Cost

OneLake storage, reads and Fabric CU are billed to **your** workspace, not to GitHub. The data sizes
are TPC-DS SF=60 ≈ 17.6 GiB, TPC-H SF=100 ≈ 27 GiB, and ETL 1000 files ≈ 52 GB of CSV. Every
engine reads the whole working set on every run. Start at SF=1.

## Failure signatures

Two rules first. A run is all or nothing: it stops at the first failed query, and so does a query
that runs past 15 minutes (`QUERY_TIMEOUT_S` in [`bench/tpch/runner.py`](bench/tpch/runner.py)).
The failed run is still published, as a failure with no time; the results page's totals count
only complete runs.

- **`AzureStorageFileSystem could not open file` from DuckDB, after `ATTACH` succeeded.** The azure
  extension is on its default transport, which fails the OneLake TLS handshake on Linux (on
  Windows it is the reverse). `config.azure_transport()` picks `curl` off Windows, and the workflows
  set `AZURE_TRANSPORT_OPTION_TYPE`. A bad credential says `Unauthorized` instead.
- **401/403 that looks like a role problem.** A tenant setting is missing. Probes 2 and 3 tell them apart.
- **pyiceberg dies inside `add_files` after the upload.** `adlfs` is missing: use
  `pyiceberg[pyarrow,adlfs]`. It imports lazily, so the install and table creation both succeed first.
- **`namespace DS0001 is not in the catalog` from smoke's catalog phase.** The lakehouse is fresh.
  Run `tpcds.yml -f sf=1` first.
- **Gluten 401s about 55 minutes into a run.** The SAS expired. The engine restarts its JVM when
  less than 15 minutes remain (`TOKEN_MIN_LIFETIME_SECONDS`). If it 401s from the first query,
  the workspace SAS setting (step 2.4) is off.
- **`NotAuthorizedException` from the Spark catalog mid-run.** The catalog cache expired and the
  fixed bearer was presented again. `CATALOG_CACHE_SECONDS` must outlive the job.

The auth smoke probes, in order:

1. Mint a storage token.
2. Fabric API: list lakehouses (service-principal setting, workspace role).
3. Iceberg REST: list namespaces (external-apps setting).
4. Create `_bench_probe.probe_<run>` and resolve its FileIO (Contributor, adlfs).
5. DuckDB reads one real parquet over `abfss://` with each transport.

Probes 4 and 5 use different HTTP stacks on purpose: 4 passed while DuckDB could not read a byte.

Credential vending is **off** on purpose (`ACCESS_DELEGATION_MODE 'none'` plus a secret). It costs
~7 s per table inside the first query that touches it, and the other engines pay nothing comparable.

## Smoke test

`smoke.yml` runs these jobs in order:

1. `plan`: generates SF=1 once and caches it.
2. `sql`: each engine runs the whole suite against local parquet, with no Azure.
3. `compare`: checks that every engine returns the same row count per query.
4. `catalog`: dispatch only. It runs the engine's real `setup()` against OneLake and two queries.

`compare` is the only correctness check in the repo. It caught chDB returning 41 rows for TPC-H Q13
where the others returned 42, because `join_use_nulls=0` fills an unmatched outer-join cell with
`0` rather than `NULL`.

Locally, with no credentials (DuckDB is a CLI on PATH, not a wheel: `bench/duckdb_cli.py`):

```bash
pip install -r requirements/smoke.txt -r requirements/duckdb_iceberg.txt
PYTHONPATH=. python .github/scripts/smoke_sql.py duckdb_iceberg   # BENCH_SUITE=tpcds for TPC-DS
```

## Adding an engine

Run [candidate_engine.yml](.github/workflows/candidate_engine.yml) first. A query engine must:

1. Run the TPC-H suite as SQL.
2. Read OneLake Iceberg tables through the REST catalog and raw files in the lakehouse Files section.
3. Create and populate an Iceberg table through the same catalog.

TPC-DS completion and additional Iceberg operations are bonuses, not entry requirements.
Daft and pandas are ETL-only exceptions, not query candidates that passed the gate.

Then wire it in. Engine lists are cross-checked by `tests/test_config.py`, `tests/test_etl.py`,
`tests/test_store.py` and `tests/test_results_page.py`.

- `requirements/<engine>.txt`, plus `etl_<engine>.txt` if it joins the ETL.
- A class with `name`, `version`, `setup`, `execute` and `close` (optionally `refresh`), per
  [`bench/tpch/engines/base.py`](bench/tpch/engines/base.py). It lives in `bench/tpch/engines/`,
  and also in `bench/etl/engines/` for the ETL.
- `ENGINES` in `bench/{tpch,tpcds}/config.py`, `ETL_ENGINES` in `bench/etl/config.py`.
- `IDENT_STYLE` in `bench/tpch/queries.py`.
- `LIGHT`/`DARK`/`LABEL` in `bench/charts.py`.
- `ADAPTERS` in `.github/scripts/smoke_sql.py`.
- The engine lists and display names in the workflows, and its `bench-engine` step in `tpch.yml` and `tpcds.yml`, fastest first.
- In [`docs/index.html`](docs/index.html): the `--<engine>` colours (light and dark), `LABEL`, and
  a row in `ENGINE_ROWS` (Engines, with Install, Runs as, Scheduling and Execution).
- Its local file cache, enabled before the first published run.
- For the Iceberg support grid: `.github/scripts/capability/catalog_capability_<client>.py`,
  `requirements/capability_<client>.txt`, the `clients` options in `capability.yml`, and `ENGINES`
  in `.github/scripts/capability/render_readme.py`.
- For the Delta support grid, only once the engine has a documented SQL path that writes Delta:
  `.github/scripts/capability/delta_capability_<client>.py` (a `DeltaProbe` subclass in
  `delta_probe.py`), `requirements/capability_delta_<client>.txt`, the `clients` options in
  `delta_capability.yml`, and `ENGINES` in `.github/scripts/capability/render_delta.py`.
- For the Hive support grid: `.github/scripts/capability/hive_capability_<client>.py` (a `HiveProbe`
  subclass in `hive_probe.py`), the `clients` options in `hive_capability.yml`, and `ENGINES` in
  `.github/scripts/capability/render_hive.py`.
- For the Power BI grid: its default and best write in `RECIPES`
  (`.github/scripts/capability/parquet_layout.py`), and the `clients` default in `parquet_layout.yml`.

Set its catalog cache from `CATALOG_CACHE_SECONDS` rather than a literal. Then run `smoke.yml`
before `tpcds.yml`.

## Engine coverage and exceptions

- **Iceblood** runs SQL and ETL. Earlier probes found a concurrent writer on a fresh
  `CREATE OR REPLACE TABLE AS` ([#1291](https://github.com/nicosuave/iceblood/issues/1291))
  and no `delta_scan` or `read_delta` in [0.1.4](https://github.com/djouallah/lakehouse_benchmark/actions/runs/51909834205).
- **Databend** uses a [nightly](bench/databend.py) for [Azure reads](https://github.com/databendlabs/databend/pull/20590),
  [decimal precision](https://github.com/databendlabs/databend/issues/20588) ([fix](https://github.com/databendlabs/databend/pull/20594))
  and [UNION ALL](https://github.com/databendlabs/databend/issues/20732) fixes. It passed TPC-DS 99/99 at SF10 and SF30.
  Its Azure reader uses a SAS rather than workload identity; long runs hit a [cached SAS issue](https://github.com/databendlabs/databend/issues/21264).
- **chDB** is outside the [default TPC-DS list](bench/tpcds/config.py). With SQL and settings adjustments,
  4.5.1 passed SF10 and SF30 but stopped at [Q67 at SF100](LEARNING.md#chdb).
- **pandas** has no SQL engine. See the [ETL findings](LEARNING.md#pandas-in-the-etl-only).

### Candidates outside the query suites

| Engine | Why | Revisit when |
|---|---|---|
| Daft | Runs 16/22 TPC-H queries. It stops at decimal precision 38, and `l_extendedprice * (1 - l_discount)` needs more. It runs in the ETL only, like pandas. | [Eventual-Inc/Daft#7532](https://github.com/Eventual-Inc/Daft/issues/7532), split into [#7601](https://github.com/Eventual-Inc/Daft/issues/7601) (decimals) and [#7602](https://github.com/Eventual-Inc/Daft/issues/7602) (`CASE`) |
| DataFusion Comet | Its native Iceberg scan declines `abfss://` (`builtin_storage_schemes` in `native/core/src/execution/operators/iceberg_common.rs`, which `CometScanRule.scala` loads since PR #6065), so OneLake scans run on the JVM anyway. It would also bypass `WorkloadIdentityTokenProvider`. | `abfss` appears in the native read list ([#6058](https://github.com/apache/datafusion-comet/issues/6058)) |
| Apache Doris | Iceberg works, but raw file functions reject `abfss://`. | [Raw file support](LEARNING.md#apache-doris-iceberg-yes-raw-abfss-files-no) |
| Firebolt Core | The catalog attaches, but `abfss://` is unsupported and `azure://` cannot take an Azure token. | [firebolt-core#90](https://github.com/firebolt-db/firebolt-core/issues/90) |
| DataFusion | The Python package lacks an Iceberg catalog, scans and writes. | [Python bindings for the Rust provider](LEARNING.md#datafusion-no-iceberg-in-python) |
| pg_lake | 3.5.3 reloads metadata per statement, taking 4-5 seconds even for the 25-row `nation` table. | Catalog caching for read-only tables |

Why chDB and plain Spark are out of default TPC-DS runs is in the comment above
`ENGINES` in [`bench/tpcds/config.py`](bench/tpcds/config.py). What broke each engine, at
what scale, and how it was fixed, is in [LEARNING.md](LEARNING.md), with one section per engine.

Back to the [README](README.md). What the runs taught is in [LEARNING.md](LEARNING.md).
