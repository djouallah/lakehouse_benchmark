# Learnings

What running small data on small compute taught us, on a 4 vCPU / 16 GB runner reading Iceberg on
OneLake. Free disk is ~87 GB, or ~105 GB once the workflows clear the toolchains for SF≥30. The
numbers come from `docs/data/*.csv`, the job logs and the commits cited. The general lessons come
first, then one section per engine.

<img alt="Only the catalog keeps state: a transient engine reads arbitrary files in a cloud bucket, then writes and reads Iceberg tables in the catalog" src="docs/architecture.png">

## The bottleneck is getting bytes off OneLake, not compute

- A query engine here spends most of its time waiting on remote reads. DuckDB with its file cache
  turned off, same wheel and same run, one line changed (c2871af):

  | | cache on | cache off |
  |---|---:|---:|
  | TPC-H SF=10, cold | 44.3 s | 80.2 s |
  | TPC-DS SF=10, cold | 92.1 s | 370.3 s |

- Stock Spark issues 2 × 4 MB reads in flight per stream (hadoop-azure defaults), so a tens-of-MB
  column chunk becomes a chain of round trips. The bench raises this to 4 × 8 MB.
- Engines share one pipe to the lakehouse. Run in parallel, every engine's time swung 20–50%
  between identical runs, so jobs run one at a time (`max-parallel: 1`, `concurrency: onelake`).

## Metadata round trips are a per-statement tax

On small data a query computes in under a second, so a fixed per-statement cost is visible.

- **Catalog.** Without a metadata cache, every statement re-resolves each table over REST. The
  defaults disagree: Spark's Iceberg catalog 30 s, Sail off. The bench sets one lifetime,
  `CATALOG_CACHE_SECONDS`, for every engine, as a fairness setting.
- **A cache setting is not always the cache you think.** Sail's `table_cache_*` caches the
  namespace *listing*, and `loadTable` still runs for every table in every statement. That leaves a
  1.5–3 s floor under Q11/Q16/Q22 ([lakehq/sail#2629](https://github.com/lakehq/sail/issues/2629)).
- **Manifests.** Iceberg's catalog cache keeps the table object, not its manifests. Spark needs the
  manifest cache as well (off by default), or Q11/Q16/Q22 have a ~5 s floor.
- **Credential vending** costs ~7 s per table, inside the first query that touches the table, so
  it is off.
- **Session start** is timed separately and kept out of totals. It is 2–9 s for DuckDB, chDB,
  Polars and Sail, 9–28 s for Spark, and 19–46 s for Spark + Gluten. A whole TPC-H SF=10 suite can
  take under a minute.

## Caches: the biggest lever, bounded by the box

- A data cache pays off **within a single cold pass**, because later queries re-read the same
  files. See the DuckDB table above. Gluten's Velox cache is off by default. Turning it on
  (8 GB SSD + 1 GB memory) took TPC-H SF=10 cold from 249.6 s to 123–160 s (fd1d3ef). The SSD
  tier is now half the free disk, at least 8 GiB (c565238), and Trino's file cache is sized the
  same way.
- It only helps while the working set fits. DuckDB, warm pass against cold:

  | | cold | warm | gain |
  |---|---:|---:|---:|
  | TPC-H SF=10 | 44.3 s | 23.9 s | 46% |
  | TPC-DS SF=10 | 92.1 s | 68.5 s | 26% |
  | TPC-DS SF=60 (~18 GiB > RAM) | 1,367.0 s | 1,280.7 s | 6% |

  So both suites now run **cold only**, and the page shows the latest run per engine and scale. Past RAM, a warm pass
  measures little and doubles the run.
- Size the cache to the disk, not the data. ClickHouse does not check free space, so an
  oversized chDB cache gives ENOSPC in the middle of a query rather than evicting. It is clamped
  at 1.5× the dataset, 2–8 GiB (`chdb_cache_gib`).

## A cache has to outlive the credential

- The Entra token lives about an hour, and a OneLake SAS at most an hour. Several engines take
  the token as a string at setup and never refresh it.
- Spark's catalog bearer is a fixed header that cannot be refreshed. When the table cache expired
  mid-run, the next lookup presented a dead bearer, and the statements after it failed. Raising
  the cache from 15 min to 2 h fixed TPC-DS SF=10 (0b65692). Raising it to 6 h, above the job
  cap, fixed SF=30/60 (680aa25).
- Where a credential must be replaced, the engine restarts between statements when less than 15
  minutes remain. The restart empties the catalog, manifest and Velox caches, and that cost is
  left in the numbers.

## Past memory: which engines hold up

Largest scale each engine completes, cold, every statement answered:

| Engine | TPC-H | TPC-DS | What breaks it next |
|---|---|---|---|
| Gluten/Velox | SF=100 (1,008 s) | **SF=100** (4,768 s; 6,757 s on Iceberg 1.11) | TPC-H SF=300: disk. A shuffle write hits `No space left on device`; memory never fails |
| Trino | SF=60 (827 s) | **SF=100** (4,018 s) | TPC-H SF=100 Q18: `EXCEEDED_LOCAL_MEMORY_LIMIT`, the 9 GB per-query cap |
| DuckDB | **SF=300** (3,227 s) | SF=60 (1,367 s) | TPC-DS SF=100 Q64: a bad join plan; first out of spill (90.4 GiB), on the latest build out of memory (12.4 GiB) |
| StarRocks | **SF=300** (3,943 s) | **SF=100** (1,969 s, 4.1.7) | TPC-DS SF=300 not run yet |
| LakeSail | SF=100 (2,476 s) | SF=10 (1,632 s) | TPC-DS SF=60 Q72: spill passes Sail's 64 GB cap; SF=100 Q64: the 10 GiB pool runs out |
| Spark-OSS | SF=60 (2,318 s) | SF=60 (9,303 s) | TPC-H SF=100 Q21: `NOT IN` forces a broadcast of ~100M keys; not even a 13 GB heap holds it |
| chDB | SF=60 (834 s) | — | TPC-H SF=100: Q4 would use 11.26 GiB in the Iceberg reader, past the 12 GB cap (run 36291516917); TPC-DS: 93/99 at SF=1 on the chdb-core main build; the other 6 are known ClickHouse issues |
| Polars | SF=100 (589 s, main build c36581695d) | **SF=100** (1,167 s, main build e691ac01b8) | Nothing yet up to SF=100, the largest scale the workflows offer. Joins still have no spill; a 100M-key group-by holds on main since #29911 |

- **Velox is the robust one.** It runs on a fixed budget of 9 GB off-heap plus 3 GB heap. It,
  Trino and Polars are the only engines that finished TPC-DS at SF=100. Not one of its failures
  at any scale came from memory: up to SF=100 every one was an expired credential, and at TPC-H
  SF=300 it is the disk (see Gluten/Velox below). Where both finish, DuckDB is faster: TPC-H SF=100 in 500 s
  against 1,008 s.
- **An engine with no memory bound dies; it does not slow down.** Polars (streaming engine, no
  limit, no spill directory) and Sail (DataFusion's pool, unbounded by default) run normally and
  then take the whole runner with them.
  - Polars 2.0.0-rc.2 at TPC-H SF=30 answered Q1–Q6 in ordinary times (27.5 / 9.2 / 8.6 / 5.5 / 13.0 /
    6.8 s), then the runner was killed 75 s into Q7 (run 36001440696).
  - Exit 143, no traceback, and no row in the results. Only the job log shows it happened.
  - It is a cliff, not a slow spill.
  - Sail was the same until it got a bound: a 10 GiB `fair` pool took TPC-H SF=30 from a dead
    runner to 21/22, and the last one, Q18, was a hash join, which DataFusion can't spill.
    Sort-merge joins (`prefer_hash_join=false`) spill, and with them Sail completes SF=30, 60
    and 100. They cost the join-heavy queries 3–5× at SF=10, where every hash table fits, so
    Sail switches to them only once the dataset passes half the pool.
    Reversed 2026-11-20: on Sail main (DataFusion 55.2) the sort-merge join's own sort is what
    failed (TPC-DS Q72 at SF=30, `ExternalSorterMerge`, run 44465345382). With hash joins at
    every scale Sail answered TPC-DS SF=30 99/99 for the first time (run 44488112168), and
    SF=100 99/99 in 6,751 s (run 44634291599). Not the workload: its fct_scada merge killed the
    runner on hash joins that same night (run 44668064334), so that leg stays on sort-merge.
  - Giving Polars a budget (`POLARS_OOC_MEMORY_BUDGET_MB`, experimental) stopped the runner dying
    but did not finish: SF=30 stalled and was cancelled (run 36238938131).
- **A hard limit fails the query, not the runner.** chDB's `max_memory_usage` (12 GB) raises
  `MEMORY_LIMIT_EXCEEDED`, and Trino's per-query cap `EXCEEDED_LOCAL_MEMORY_LIMIT`. The run then
  stops there: since 2026-10-09 a run is all or nothing. It stops at the first failed query, or at
  a query past 15 minutes, and publishes as a failure with no time.
- **Spilling is only as good as the plan.** DuckDB's Q64 takes 24.9 s at SF=60. At SF=100 the
  same bad join order spills until it hits 90.4 GiB.
- **The ETL is not memory-bound.** Every engine finishes 1000 files (52 GB of CSV) in every run. The engines stream the CSVs and never hold the dataset.

## Gluten/Velox

- **The nightly, not the release.** Gluten 1.7.0 (2026-08-26) ships a Spark 4.1 bundle; the bench
  runs Apache's nightly 1.8.0-SNAPSHOT, which is ahead of it. The bundle is tested on Spark 4.1.1,
  so this engine pins pyspark 4.1.1 while Spark-OSS runs 4.1.3. Compiling Velox in CI (hours, tens
  of GB) was ruled out.
- **Getting it to read OneLake took five fixes, each found by a smoke run.**
  1. Velox's ABFS connector only knows SharedKey, OAuth *with a client secret*, and SAS. There is
     no secret and OneLake has no account key, so the engine mints a 1-hour user-delegation SAS
     (bd46001).
  2. An unscoped `fs.azure.account.auth.type` key crashed the native backend at startup:
     `substr: __pos (which is 27) > __size (which is 26)`. Velox cuts an account name off every
     such key, so only account-scoped keys can be used (apache/gluten#10488).
  3. `NoClassDefFoundError: SparkBatchQueryScan`. Gluten sits on the app classpath and could not
     see Iceberg in `spark.jars.packages`' child loader. Fix: resolve the jars first and put them
     on `extraClassPath` (8e0a936).
  4. `Problem with the SSL CA cert`. The bundle's libcurl was built on CentOS and looks in
     `/etc/pki/tls/certs`, so CI symlinks Ubuntu's bundle there (d4901a2).
  5. ANSI. With ANSI off, TPC-DS's double-quoted aliases fail to parse. With ANSI on, Gluten hands
     every plan back to Spark. The answer is ANSI on with `ansiFallback=false`, so Velox executes
     ANSI itself (2588769).
- **The SAS lives an hour.** TPC-DS SF=100 answered Q1–Q74, then every statement from Q75 on got
  `401`, 54 minutes in (run 35998250865). Swapping the SAS in a live session doesn't work: Gluten
  builds Velox's ABFS config once, at backend init. So the engine restarts its JVM between
  statements once less than 15 minutes of SAS remain (d43a4e4). The next run finished 99/99
  with two restarts.
- **Its cache is off by default.** Velox has a two-tier file cache, and turning it on (8 GB SSD +
  1 GB memory; the SSD tier is now half the free disk) took TPC-H SF=10 cold from 249.6 s to 123–160 s (fd1d3ef). The load quantum must
  be 8 MB: Gluten's default of 256 MB refused to start ("only support up to 8MB load quantum
  size on SSD cache", 4ec3161).
- **Q72 is a known Gluten problem** (apache/gluten#8417). Gluten forces shuffled hash joins, and
  Q72's join chain explodes under them. The fix is Gluten's own TPC-DS benchmark config: SHJ
  stays forced, with `physicalJoinOptimizeEnable` at level 18, runtime bloom filters, no memory
  over-acquire, and 9g off-heap / 3g heap. That took Q72 at SF=1 from 36.8 s to 5.1 s, and a
  six-query smoke from 55.1 s to 20.4 s (5284048). Turning SHJ off got nowhere, and so did
  Spark's CBO.
- **More reads in flight didn't help.** IO threads 4→16 with row-group prefetch 1→4 was slower on
  every query: 31.7 s against 20.4 s (914a548, reverted).
- **At TPC-H SF=300, spill to disk is the ceiling.** Memory holds: Velox spills inside its 9 GB
  budget, and the runner has ~105 GB of free disk for it. What runs out is that disk.
  - Run 36304713315: `/` filled about 15 minutes into the queries, and the runner itself died
    (`No space left on device` on the runner's own log file, so no job log survived). Spark keeps a
    finished query's shuffle files until the JVM collects the shuffle (forced every 30 minutes),
    so every earlier query's shuffle was still on disk.
  - `spark.sql.classic.shuffleDependency.fileCleanup.enabled` (Spark 4.1) now deletes them at the
    end of each query. Run 36306511351 then failed inside a single query, about 19 minutes in,
    with the runner still alive:
    `GlutenException: Native shuffle write: ShuffleWriter stop failed - IOError: Error writing
    bytes to file. Detail: [errno 28] No space left on device`.
  - `/mnt` is not a second disk on these runners. `df` shows the same `/dev/root` for `/` and
    `/mnt`, so moving the spill there changes nothing.

### The ETL's CSV read runs on plain Spark, not Velox

- Run 36214140962, 2026-09-26 (10 files): the ETL load succeeds, but the log says
  `Validation failed for plan: Scan csv ... Unsupported file format TextReadFormat`. Plain Spark
  reads and parses the CSVs; Velox only runs the filter, casts and Parquet write after that.
- Why: open-source Gluten on Spark 4.x has no CSV reader. Velox itself cannot read CSV
  (apache/gluten#5414, open). Gluten used to have an Arrow-based CSV reader behind
  `spark.gluten.sql.native.arrow.reader.enabled`, but it was switched off for Spark 4
  (apache/gluten#11190) and then deleted (#12130, #12737). No setting brings it back.
- Effect on the ETL numbers: expect Gluten/Velox's load time to be close to Spark-OSS,
  because the CSV parse is most of the work.

## DuckDB

- The read benchmark keeps the defaults for `memory_limit`, `temp_directory` and `threads`.
  It enables `external_file_cache_spill` so evicted remote blocks can be reused from disk
  within a run. Earlier results used the RAM-only file cache.
- **The external file cache is the only cache it turns on by itself**, and it is worth
  1.8–4× in a single cold pass (see the table at the top). The object, HTTP-metadata and
  parquet-metadata caches stay off.
- **TPC-DS SF=100 Q64.** It ran ~257 s, then failed with `OutOfMemoryException: failed to offload
  data block of size 256.0 KiB (90.4 GiB/90.4 GiB used)` (run 36246050559). That is DuckDB's spill
  ceiling, hit with 105 GB of disk free. The same query takes 24.9 s at SF=60; the join order is
  what blows up (duckdb/duckdb#21896). On the `2.0.0.dev2610011535` build it fails sooner, at the
  memory limit: `could not allocate block of size 256.0 KiB (12.4 GiB/12.4 GiB used)` (run
  37181326822). `v2.0.0-alpha46057` fails both ways: at the memory limit in the benchmark (run
  38054455096), and at the spill ceiling, 90.8 GiB after 258 s, when Q64 is the only query (plans
  run 38057700184). Its own estimate for the last join is 5.5 quadrillion rows. Trino answers it in
  149 s, and no join in its plan makes more than ~300K rows.
  **Fixed on main by duckdb/duckdb#27493** (merged 2026-10-20, not in v2.0.0, backport to
  v2.0-cyanoptera pending): DuckDB used to estimate a `<>` join like a range join (cross product /
  tdom^(2/3)), so `cd1.cd_marital_status != cd2.cd_marital_status` looked small (249M) and ran as an
  early nested loop. Now it is estimated at nearly a cross product, and the `!=` becomes a second
  condition on the `ss_customer_sk = c_customer_sk` hash join. Q64 at SF=100 on `v2.1.0-alpha49809`:
  30.0 s, no spill, 9.1 GiB peak, no join above 1.9M rows (tmp_duckdb_main_plans run 39924692760).
  This needed no Iceberg column statistics (duckdb-iceberg#1110 still open).
  The bench moved to the main nightly for it: TPC-DS SF=100 on alpha49809 is 99/99 for the first
  time (run 39925825256), Q64 124 s and Q19 37 s cold (222 s on 2.0.0.dev2610011535). The other 97
  took 2,604 s; the two full 2.0 runs took 2,471 s and 1,128 s for the same 97, so that part is
  run-to-run spread, not this change.
- **TPC-DS Q19 is a cross product.** DuckDB joins customer × customer_address × store with a
  nested loop on `substring(ca_zip, 1, 5) != substring(s_zip, 1, 5)`, the only condition between
  them: 767M rows at SF=100 where it guessed 14.8M, 25 GiB spilled, ~200 s (plans run 38057700184).
  It does this before the month and the item filters have shrunk store_sales to 160K rows. Trino
  joins those first, and none of its joins makes more than 205K rows.
  **Fixed on main by duckdb/duckdb#27493**, the same change as Q64: the nested loop is gone, the
  `!=` is a second condition on the customer hash join, and store_sales is joined to store and item
  first. Q19 at SF=100 on `v2.1.0-alpha49809`: 16.7 s (was 199.9 s), no spill, 3.0 GiB peak, no
  join above 2M rows (run 39924692760).
- **TPC-H SF=300 now completes on the nightly CLI** (run 37429290996, 2026-10-06,
  `v2.0.0-alpha44357`): 22/22 cold in 3,227 s, Q18 in 155 s, Q21 the slowest at 614 s.
  duckdb/duckdb#22474 is still open; the change is almost certainly duckdb/duckdb#26246 (merged
  2026-09-30, in alpha44357, not in any 2.0 wheel yet -- the Oct 1 wheel's core is 101 commits
  behind it). `memory_limit` bounded live buffers but not RSS: jemalloc keeps freed spill buffers
  resident as dirty pages until its decay runs, so a spilling aggregate grew RSS past the box while
  the buffer manager stayed under its limit -- the dead runner below. The buffer pool now purges
  the allocator once freed-but-resident bytes would push usage past the limit. Not A/B-tested. Row counts match StarRocks' SF=300 run except Q11
  (280,546 vs 280,725): Q11 keeps groups above a fraction of the total, so groups at the threshold
  flip with float summation order, and StarRocks was a few rows off at SF=30 and 60 too, where
  DuckDB, chDB and Trino agreed. The history of the failure, before that:
- **TPC-H SF=300 Q18 took the runner down** (run 36297418366). The job died 80 minutes in with
  "The hosted runner lost communication with the server": no job log, no result row. The timing
  puts it in Q18. At SF=200, Q1–Q17 take 889 s, and SF=300 ran 1.6× slower on Q1–Q8, so Q18
  started around minute 24 and ran ~55 minutes. At SF=200 it takes 60 s.
  - Q18 is `GROUP BY l_orderkey HAVING sum(l_quantity) > 300` over 1.8 B rows, ~450 M groups.
  - That shape is an open DuckDB problem. Past ~1 M groups the hash aggregate's local states are
    never compacted, so memory and spill grow with the input rows, not the groups
    (duckdb/duckdb#22474, open, no PR as of 2026-09-28). Its repro is Q18's shape: 1 B rows into
    2 M groups fails at 4 GB with an 8 GB spill cap. Q18 at SF=100 hit an OOM before
    (duckdb/duckdb#10192).
  - Not a regression. A high-cardinality `GROUP BY` on lineitem that passed on 1.3.2 fails on
    1.5.2, and DuckDB closed it as expected: 1.3.2 undercounted and ran 50% over its limit; the
    query just needs that much memory (duckdb/duckdb#22578).
  - Merged spill work doesn't cover it: #24499 spills arena-backed states (strings, `first`,
    `list`), and Q18's `sum` state is fixed-size.
  - A dead runner, not an `OutOfMemoryException`, is the sign of memory the buffer manager doesn't
    count: `memory_limit` (80% of RAM by default) never trips, and the box runs out first.
- **The azure extension's default transport fails OneLake's TLS handshake on Linux**, while the
  catalog `ATTACH` (plain HTTPS through the iceberg extension) succeeds. Every data-file read then
  fails with `AzureStorageFileSystem could not open file`, which reads like a credential problem.
  The fix is `curl`, which `config.azure_transport()` picks off Windows. On Windows it is the reverse.
- **Credential vending works but costs ~7 s per table** inside the first query that touches it.
  It is off (`ACCESS_DELEGATION_MODE 'none'` plus a `CREATE SECRET`).
- **Its Iceberg writer was tried for TPC-DS generation and dropped.** At SF=10 it wrote
  `store_sales` (1.2 GB) in 30 s, then hung on `inventory` (133 M rows) for 45 minutes (run
  35726316639). Generation then wrote parquet with DuckDB and registered it with pyiceberg
  `add_files`, the same path as TPC-H.
- **dsdgen output differs between DuckDB 1.5.5 and the 2.0 nightly**: same row counts, different
  values. While DuckDB generated TPC-DS, the generator had to be the DuckDB engine's own build.
  Since 2026-10-20 both suites come from tpcgen-cli 4.0.0 (output matches the C `dsdgen`; pinned
  in requirements/catalog.txt and smoke.txt), so no engine is also the generator. 4.0.0 also
  writes Iceberg field ids itself, which ended the pyarrow rewrite TPC-H paid for Polars.
- **The engine is the nightly CLI, not the PyPI dev wheel** (2026-10-06). The wheel only moves to
  a new core when duckdb-python merges a submodule bump, a manual PR: `2.0.0.dev2610011535` was on
  `alpha43763` while the nightly was at `alpha44578`. But the newest nightly CLI usually cannot load
  iceberg: DuckDB publishes a nightly's extensions only when its "Deploy extensions" job runs, which
  is skipped if any extension build fails (1 of the last 10 nightlies). So
  `.github/scripts/duckdb_nightly.py` takes the newest nightly whose iceberg, avro, azure and
  httpfs are on extensions.duckdb.org (tpcds too, until generation moved to tpcgen-cli). `bench/duckdb_cli.py` drives one CLI process per run
  over stdin.
- **A nightly that never deployed can still be used from its own artifacts** (2026-10-15).
  alpha48043 (run 38578625719) built every Linux job, then sat `queued` on the osx_amd64 extension
  builds, so "Deploy extensions" never ran. Its run artifacts hold the ones we need:
  `cloud-extensions-linux_amd64` (iceberg, azure), `core-extensions-linux_amd64` (avro),
  `release-core-extensions-linux-amd64` (httpfs, tpcds). Those builds are UNSIGNED (the 256-byte
  signature footer is zeros), so the picker puts them in a local repository, sets
  `DUCKDB_EXTENSION_REPO`, and the CLI runs with `-unsigned` and `custom_extension_repository` /
  `autoinstall_extension_repository` pointing there. Deployed extensions still win for the same
  run; a newer run from artifacts beats an older deployed one.
- **v2.0.0 (2026-10-21) to 2026-10-23 the engine was the released CLI.** Since 2026-10-23
  `.github/actions/duckdb-cli` takes the newest `Main (alphaN)` nightly on duckdb/duckdb `main`
  whose "Deploy extensions" job succeeded (signed extensions on extensions.duckdb.org), because
  main has duckdb/duckdb#27493 (TPC-DS Q19/Q64 below) and v2.0.0 does not. No unsigned-artifact
  path: a nightly without deployed extensions is skipped.

## Spark-OSS

- **Cost-based join reordering is off by default** in Spark 4.1 (`spark.sql.cbo.*` all false).
  AQE re-plans joins at runtime but never reorders them, so Spark joins in the order the SQL is
  written. TPC-DS Q72 in its written order took 341 s at SF=10 (run 35789548458), 16% of Spark's
  2,170 s suite. DuckDB answers it in 3.4 s.
  - Turning CBO on made it worse. With Iceberg's statistics, Q72 at SF=1 was still running after
    7 minutes where it had taken 21 s.
  - Spark's `ANALYZE TABLE` doesn't support Iceberg tables, so a better plan needs Puffin NDV stats.
- **TPC-H SF=100 Q21 fails twice, 21/22** (runs 36016179553, 36151085980). The error is
  `STAGE_MATERIALIZATION_MULTIPLE_FAILURES`, "Not enough memory to build and broadcast the table",
  after ~3.5 minutes. It passes at SF=60 in 280 s.
  - It's not AQE's choice. Q21 is written `l_orderkey NOT IN (subquery)`, and every Iceberg
    column here is nullable, so Spark must plan a *null-aware* anti join. Spark always broadcasts
    those (`BroadcastHashJoin LeftAnti ... true`), whatever the thresholds say. The build side at
    SF=100 is ~100M order keys.
  - Nothing in config holds it (temp-CI runs 36287446363, 36289407788): both broadcast thresholds
    at -1, `spark.memory.fraction` 0.8, a 13 GB heap, and both together all fail the same way at
    ~230 s. The build needs more than one JVM on a 16 GB box can have.
  - The fix would be the query: `NOT EXISTS` is a plain anti join and sort-merges. The bench
    rewrites SQL only to make it portable, never to make one engine faster, so this stays a
    failure. Gluten passes it, building off-heap in Velox.
  - An engine gets a totals bar at a scale only when every statement completes, so Spark-OSS has
    no TPC-H SF=100 bar.
- **Its catalog bearer cannot be refreshed.** Iceberg's `token` property sends a fixed header, and
  Fabric advertises no OAuth token endpoint. Storage is fine: hadoop's
  `WorkloadIdentityTokenProvider` mints ABFS tokens from the OIDC assertion indefinitely. The
  catalog is not.
  - Every time the table cache expired, the next lookup presented a dead bearer:
    - 21 statements of TPC-DS SF=10 failed with `NotAuthorizedException` at a 15-minute cache;
    - 15 statements from Q62 on at SF=30 and SF=60 failed at a 2-hour cache.
  - Fix: the cache went to 6 h (above the job cap), and the session restarts on a fresh bearer
    when less than 15 minutes remain (0df4505).
- **Two Iceberg defaults cost it seconds per statement.**
  - The catalog cache expires after 30 s.
  - The manifest cache is off, so every statement re-reads the manifest list and every manifest
    over ABFS. That is a ~5 s floor under Q11, Q16 and Q22, which don't touch lineitem.
  - Both are on now.
- **hadoop-azure's read defaults are timid.** Queue depth 2 × 4 MB requests means a tens-of-MB
  column chunk becomes a chain of round trips, two at a time; Q6 took 11 s where Sail took 3 s.
  Raised to 4 × 8 MB, which exactly fills the 16-buffer pool.
- **TPC-DS SF=30 and SF=60 take the same time** (9,280 s against 9,303 s), so the time goes to
  per-query overhead and bad plans (Q9, Q72, Q23, Q28), not to data volume. At SF=100 it was
  cancelled after 2 h 54 min with 27 queries done (run 36131888999). The 15-minute query limit
  now ends such a run much sooner.
- **It stays on Spark 4.1.3.** Spark 4.2 has no released Iceberg runtime: 1.11 stops at 4.1, and
  1.12 leaves 4.2 out. An Iceberg-main nightly ran the ETL but hung TPC-H Q21 at SF=1.

## chDB

- **It was returning a wrong answer, and only the smoke test's row-count compare saw it.** chDB
  returned 41 rows for TPC-H Q13 where every other engine returned 42.
  - ClickHouse defaults to `join_use_nulls=0`, which fills an unmatched outer-join cell with the
    column's default value (`0`) instead of `NULL`.
  - So `COUNT(o_orderkey)` counted the unmatched rows, and the `c_count=0` group vanished.
  - Every published chDB result was wrong until then, at every scale, and invisible to a timing
    chart. It now runs `SET join_use_nulls = 1`, plus `union_default_mode = 'DISTINCT'`, which
    TPC-DS needs.
- **TPC-H SF=60 went from 14/22 to 22/22 (834 s)** with three changes (runs 36016149239,
  36287421972, 36289383167):
  - `JSONDecodeError` on Q4, Q8, Q10 and Q22 was the bench's bug. Each followed a memory error,
    and the failed statement's JSON came back in front of the next one's. A throwaway `SELECT 1`
    after an error now takes the leftover.
  - The bench forced `join_algorithm='grace_hash,hash'` and 5 GB spill thresholds, from before
    ClickHouse had its own. The 26.x defaults (`max_bytes_ratio_before_external_*` = 0.5, the join
    one switching to grace hash only when memory runs short) recovered Q3, Q7 and Q9.
  - Q21 needed 10.41 GiB against a 9.31 GiB cap: its `IN`/`NOT IN` subqueries are hash sets of
    ~100M keys, which don't spill. The cap is now 12 GB a query and 13 GB the process, DuckDB's
    default share of this runner.
- **TPC-DS no longer crashes, but 6 of 99 queries fail.** With chdb-core 26.9.0, chDB aborted in
  glibc on its first TPC-DS query (`pthread_mutex_lock.c:94 assertion failed`, exit 134). The
  chdb-core main build (chdb-io/chdb-core@6b4015b6b0, engine 26.9.2.1) runs 93/99 at SF=1, 92 of
  them checked over OneLake too, with the same row counts as DuckDB (runs 38040069896,
  38040272246, 38041411988). The 6 failures are known ClickHouse behaviour:
  - Q36, Q66: an aggregate with its column's name as alias (`sum(x) AS x`), [ClickHouse#9715](https://github.com/ClickHouse/ClickHouse/issues/9715).
  - Q47, Q57: with three or more tables in FROM, `v1.a` keeps the name `v1.a`, so the outer query
    can't find `a`. Two tables work. [ClickHouse#34697](https://github.com/ClickHouse/ClickHouse/issues/34697).
  - Q75: `SUM` over a `CASE` mixing Decimal and Float64, [ClickHouse#106707](https://github.com/ClickHouse/ClickHouse/issues/106707)
    (`allow_lossy_numeric_supertype` avoids it).
  - Q18: `CAST(NULL AS decimal(12, 2))` is an error, not NULL (`cast_keep_nullable = 1` avoids it).
  - Since 2026-12-07 the bench sets `cast_keep_nullable` and `allow_lossy_numeric_supertype`: Q18 and
    Q75 pass, and SF=10 reaches Q36 (run 47726631989). `prefer_column_name_to_alias` fixes Q36 and
    Q66 but breaks Q33, Q56, Q60, Q71 and Q77, and `multiple_joins_try_to_keep_original_names`
    doesn't fix Q47 or Q57 (smoke run 47729418220), so neither is set.
  - Instead sql/tpcds.sql stops naming an aggregate after its own column (Q36 `AS net_profit`, Q66
    `AS jan_sales_total`...) and names Q47/Q57's v2 columns explicitly (`v1.d_year AS d_year`).
    Same results on every engine (DuckDB before/after, smoke 47731471687). chDB TPC-DS SF=10: 99/99
    in 605 s (run 47732045016).
  - Q49 failed too, on the bench's SQL: it named a subquery `CATALOG` and then used
    `catalog.item`. ClickHouse names are case-sensitive. sql/tpcds.sql now writes `catalog`, as the
    spec does.
- **Its filesystem cache doesn't check free space.** A `max_size` bigger than the disk is an
  ENOSPC mid-query, not an eviction. The Fabric notebook this came from asked for 150 GiB, 10×
  the runner's disk. The cache is now 1.5× the dataset, clamped to 2–8 GiB (`chdb_cache_gib`).
- **TPC-DS SF=100 stops at Q67, and no setting fixes it.** `RollupTransform` keeps every row of the
  `ROLLUP` in memory and can't spill. On 4.5.1 the query died before it, in the adaptive GROUP BY's
  merge; with `enable_adaptive_aggregator = 0` on 4.6.0 it gets to the ROLLUP and dies there, at the
  same 11.18 GiB cap (runs 47738300205, 50939612832). Retry when ClickHouse's ROLLUP can spill.
- **Delta on OneLake: no.** `deltaLakeAzure()` takes no bearer token, the only credential a Fabric
  notebook has, so chDB is not in the Delta grid. It reads with a SAS or workload identity (chDB
  4.6.0, run 50945879497), which doesn't count. Retry when the Delta reader takes a token, as the
  Iceberg catalog does (`onelake_bearer_token`).

## Polars

- **The main build finishes both suites at SF=100.** pola-rs/polars@e691ac01b8, the build then pinned
  in `requirements/polars_iceberg.txt` (769413ba3f since), answers TPC-DS 99/99 at every scale:
  - SF=10: 256 s (run 37943815509)
  - SF=30: 271 s (run 37945726671)
  - SF=60: 764 s (run 37948405184). This is the fastest result at SF=60. StarRocks takes 902 s and
    fails Q49, and DuckDB takes 1,367 s.
  - SF=100: 1,167 s (run 37951147158). Only Gluten also finishes, in 4,768 s. DuckDB fails Q64.
  - Its slowest queries at SF=100 are Q67 (65 s), Q64 (63 s) and Q72 (61 s).
  - On TPC-H SF=10 it takes 57.9 s (run 37947617200). DuckDB is faster at 44.3 s.
- **Why main is fast now.** The optimizer work that went into 2.0 and main between August and
  October 2026:
  - Join reordering: [#28985](https://github.com/pola-rs/polars/pull/28985), and
    [#29038](https://github.com/pola-rs/polars/pull/29038), which makes it use scan statistics.
  - Dynamic predicates for hash joins: [#29312](https://github.com/pola-rs/polars/pull/29312).
  - Bloom filters pushed into the probe side: [#29423](https://github.com/pola-rs/polars/pull/29423).
  - Better costing for reused subplans: [#29250](https://github.com/pola-rs/polars/pull/29250).

  Before this, joins ran in the order the SQL wrote them. TPC-DS star joins suffered most.
- **A group-by with one group per row no longer kills the runner.** The workload's
  `assert_fct_scada_grain` groups ~100M rows on a unique key. Before
  [#29911](https://github.com/pola-rs/polars/pull/29911) the streaming group-by held every key in
  memory: 15.5 GB at 75M rows, killed at 109M, with `POLARS_OOC_MEMORY_BUDGET_MB` or without
  (runs 39558133289, 39558143340). Main 4426a548fd finishes 109M rows at 14.2 GB peak in 214 s
  (run 39560656080).
- **The workload's fct_summary hit 15 GB on two plan choices, not on missing spill.** Its daily
  branch joins fct_scada to dim_duid and fct_price, cut to the rebuild dates by
  `s.DATE IN (SELECT date FROM rebuild_dates)`. On main 4426a548fd the runner died in it
  (39703181069) or passed at 14.98 GB (39712751864), on the same SQL. A synthetic repro of the
  shape (`.github/scripts/tmp/`, main 34cc5185a9) found two causes:
  - [#30185](https://github.com/pola-rs/polars/issues/30185): join reordering joins dim ⋈ price
    on `region` (5 values) first, a near-cross join: 5,539 MB against 555 MB with
    `QueryOptFlags(join_order=False)`.
  - [#30186](https://github.com/pola-rs/polars/issues/30186): the semi join stays above the
    inner joins, though its key is a fact column; pushed by hand, 764 MB against 391 MB. #29289
    and #29443, which push semi joins below inner joins, are in the build and don't fire.

  Filtering fct_scada and fct_price to the rebuild dates before the joins, in the model's SQL,
  took fct_summary from 269 s to 68 s and the build's peak from 14.98 to 12.05 GB (run
  39717027666, same rows, grade green). The workload tunes each engine's SQL this way; only
  the merge is the same everywhere.
- **2.0.0-rc.2 was fine at TPC-H SF=10 (82–106 s) and gone at SF=30.** It used the streaming
  engine with 4 threads and no memory limit. At SF=30 the runner was OOM-killed 75 s into Q7. At
  TPC-DS SF=10 the runner "lost communication with the server" 55 minutes in. See "Past memory"
  above.
- **Three correctness bugs, all found by comparing row counts across engines on identical data:**
  - [pola-rs/polars#29449](https://github.com/pola-rs/polars/issues/29449): `scan_iceberg`
    decodes negative decimal bounds as unsigned, so TPC-DS q13/48/49/85 fail with "decoded value
    for decimal exceeded precision".
  - [#29462](https://github.com/pola-rs/polars/issues/29462): the same decoder. A filter on a
    decimal column returns **no rows**, silently, when a file's bounds are equal and negative.
    TPC-DS q43 returns 0 rows instead of 6.
  - [#29461](https://github.com/pola-rs/polars/issues/29461): a 2.0.0-rc.2 regression. TPC-DS
    q11 and q31 return one row fewer than rc.1, DuckDB, Spark and Sail, on plain parquet.
    Bisected in CI by pinning rc.1 for one run.
- **2.0.0 (2026-10-06) fixes all three, and breaks TPC-H Q11 at every scale**
  ([#29762](https://github.com/pola-rs/polars/issues/29762)). `SUM(decimal) * (0.0001 / SF)` is
  now `Decimal(38, 12)` instead of `Float64`, and the CROSS JOIN filter against the
  `Decimal(38, 2)` value becomes an inequality join whose `search_sorted` rejects decimals of
  different scales. Bisected rc.2 vs 2.0.0 in a temporary CI job. TPC-DS SF=1 is 99/99 and
  matches DuckDB.
- **TPC-DS Q72 over `scan_iceberg` is the SF=10 killer** ([#29768](https://github.com/pola-rs/polars/issues/29768)).
  Run 37469601767 answered Q1-Q71 in ~6 minutes, then Q72 ran 15 minutes until the runner killed
  it (exit 143). On the same files Q72 is 2.1 s / 0.54 GiB with `scan_parquet` and killed at
  13 GiB after 141 s with `scan_iceberg` (local SQLite catalog, so not OneLake); at SF=1, 0.2 s /
  0.37 GiB against 15.2 s / 6.05 GiB. DuckDB: 0.4 s.
- **Main after 2.0.0 fixes Q11 and Q72 and breaks TPC-DS Q4** ([#29822](https://github.com/pola-rs/polars/issues/29822)).
  A wheel of pola-rs/polars@c36581695d (built in a temporary CI job) ran TPC-H SF=30 at 22/22,
  142 s cold, against 21/22 and 192 s on 2.0.0 (run 37862297743). Over a local Iceberg catalog
  at TPC-DS SF=10 it took Q72 from OOM to 2.6 s, but Q4 went from 34 s / 2.5 GiB to over 12 GiB
  in 5 s, which is what stalled bench run 37859527146. The plan on main reorders Q4's six
  `year_total` self-joins (`__POLARS_JOIN_ORDER_*`); 2.0.0 keeps the SQL order.
  `use_metadata_statistics=False` does not help, and `scan_parquet` on the same files is fine.
  The same build completes TPC-H SF=60 (22/22, 279 s, run 37871297077) and SF=100 (22/22,
  589 s, run 37872115807): second to DuckDB's 500 s at SF=100, ahead of StarRocks, Gluten and
  Sail, with every row count matching theirs. Q21 (116 s) and Q18 (102 s) are its slowest.
  Q4 was fixed on main on 2026-10-09. The e691ac01b8 build runs Q4 in 5.2 s at SF=10 over OneLake.
- **Tables are scanned by name through the catalog** (`scan_iceberg("ns.table", catalog=...)`),
  as a maintainer suggested on [#27776](https://github.com/pola-rs/polars/issues/27776): lazy,
  with the REST scan and manifest caches of #29790 / #29623. The registration loop stays, because
  Polars SQL has no catalog. There is no data-file disk cache to turn on: Polars 2.0 removed it.
- **The capability grid asks Polars in SQL only, as every engine (2026-10-23).** Its column is
  Polars' SQLContext with the REST catalog attached by `register_catalog`, sent the statements the
  other SQL engines take; `sink_iceberg`, `pl.delete_iceberg` and `scan_iceberg` are no longer
  credited. On main 34e7970e37 that is 2 cells of 39, file pruning and DROP TABLE ... PURGE
  ([39902372275](https://github.com/djouallah/lakehouse_benchmark/actions/runs/39902372275)):
  CREATE TABLE, INSERT, DELETE, UPDATE, MERGE, TRUNCATE, ALTER and CREATE SCHEMA on a catalog table
  are all refused, so the column sits last, after Databend. The Python API notes below are what
  the grid used to read.
- **Iceberg writes go through `sink_iceberg`, and Polars has no DDL.** What the capability grid
  showed before, and what was filed:
  - Fixed: Polars now creates the table it sinks. [#29845](https://github.com/pola-rs/polars/issues/29845)
    was fixed on main by [PR #29908](https://github.com/pola-rs/polars/pull/29908),
    `sink_iceberg(create_if_not_exists=True)`, which makes an unpartitioned table from the frame's
    schema. It is in no release yet, so the capability probe runs the main build. That fills
    Polars' CREATE TABLE and CREATE TABLE AS SELECT cells.
  - Creating a missing namespace
    ([#29968](https://github.com/pola-rs/polars/issues/29968)) was fixed on main by
    [PR #30087](https://github.com/pola-rs/polars/pull/30087),
    `sink_iceberg(create_namespace_if_not_exists=True)`: the Create namespace cell is a yes. Polars
    has no way to drop one ([#30212](https://github.com/pola-rs/polars/issues/30212), closed, see below), so Drop namespace is a no, as for chDB.
  - Fixed on main: the `bucket` partition transform ([#29844](https://github.com/pola-rs/polars/issues/29844),
    [PR #30091](https://github.com/pola-rs/polars/pull/30091)).
  - Fixed on main 2026-10-20, not yet released: delete rows by predicate ([#29843](https://github.com/pola-rs/polars/issues/29843)),
    `pl.delete_iceberg` ([PR #30032](https://github.com/pola-rs/polars/pull/30032)). PR #30032 also
    closed overwrite by filter ([#29842](https://github.com/pola-rs/polars/issues/29842)) by mistake; its fix,
    [PR #29909](https://github.com/pola-rs/polars/pull/29909), merged 2026-10-22 (no grid row).
  - Fixed on main 2026-10-22: SQL `DROP TABLE [IF EXISTS] ... [PURGE]` on a `register_catalog`
    catalog ([#29896](https://github.com/pola-rs/polars/issues/29896),
    [PR #30247](https://github.com/pola-rs/polars/pull/30247)). Probed on main 34e7970e37: the
    table leaves the catalog and its data files are deleted, so Drop table with purge is a yes
    ([39899985235](https://github.com/djouallah/lakehouse_benchmark/actions/runs/39899985235)).
  - Open: SQL writes to Iceberg, [#29892](https://github.com/pola-rs/polars/issues/29892)–[#29895](https://github.com/pola-rs/polars/issues/29895)
    (CREATE TABLE, INSERT, DELETE, UPDATE). Reading a catalog in SQL is on main
    (`SQLContext.register_catalog`, [PR #30113](https://github.com/pola-rs/polars/pull/30113)). On
    main, `CREATE TABLE` on a catalog name reports success and writes nothing (comment on #29892).
  - **Closed by Polars, too many at once.** On 2026-10-22 we filed 19 AI-generated issues, one per
    gap, in about 3 minutes (main `fd703335f7`). A maintainer closed them all the same day under
    [AI_POLICY.md](https://github.com/pola-rs/polars/blob/main/AI_POLICY.md): "You also opened
    dozens of closely related issues at a time, this is not welcome"
    ([#30222](https://github.com/pola-rs/polars/issues/30222)). The volume is the likely trigger.
    The dashboard lists them again (2026-10-23) as closed, not fixed, the way it shows every engine's: the gaps are still there. The issues were: operations Polars has no API
    for (pyiceberg needed today): drop table [#30211](https://github.com/pola-rs/polars/issues/30211), drop namespace [#30212](https://github.com/pola-rs/polars/issues/30212), update rows
    [#30213](https://github.com/pola-rs/polars/issues/30213), drop column [#30214](https://github.com/pola-rs/polars/issues/30214), rename column [#30215](https://github.com/pola-rs/polars/issues/30215), partition evolution [#30216](https://github.com/pola-rs/polars/issues/30216),
    table property [#30217](https://github.com/pola-rs/polars/issues/30217), sort order [#30218](https://github.com/pola-rs/polars/issues/30218), metadata tables [#30219](https://github.com/pola-rs/polars/issues/30219), branch [#30220](https://github.com/pola-rs/polars/issues/30220),
    tag [#30221](https://github.com/pola-rs/polars/issues/30221), compaction [#30222](https://github.com/pola-rs/polars/issues/30222), rewrite manifests [#30223](https://github.com/pola-rs/polars/issues/30223); upsert is [#23197](https://github.com/pola-rs/polars/issues/23197).
    `pl.len()` comes from the metadata but min/max open the data files: [#30224](https://github.com/pola-rs/polars/issues/30224). SQL parity
    with the Python API: TRUNCATE [#30225](https://github.com/pola-rs/polars/issues/30225), INSERT OVERWRITE [#30226](https://github.com/pola-rs/polars/issues/30226), time travel
    [#30227](https://github.com/pola-rs/polars/issues/30227), CREATE SCHEMA [#30228](https://github.com/pola-rs/polars/issues/30228), ALTER TABLE ADD COLUMN [#30229](https://github.com/pola-rs/polars/issues/30229); SQL MERGE is [#22185](https://github.com/pola-rs/polars/issues/22185).
    2026-11-12, main fad42ed7f0: SQL `MERGE INTO` ([#30633](https://github.com/pola-rs/polars/pull/30633)), min/max/count from the
    manifest statistics ([#30690](https://github.com/pola-rs/polars/pull/30690)) and metadata tables `t$snapshots` ([#30697](https://github.com/pola-rs/polars/pull/30697)) merged.
- **The dbt project runs on Polars** (fabric-dbt-examples [run 39257525479](https://github.com/djouallah/fabric-dbt-examples/actions/runs/39257525479),
  2026-10-19): 50 CSV files, `fct_summary` matches Spark row for row (3,078,798 rows; the sums
  differ only in float rounding). Two changes got it there: one SQL `read_csv()` over the file
  list ([PR #30047](https://github.com/pola-rs/polars/pull/30047), on main) instead of a
  `UNION ALL` per file, which holds every file at once ([#30029](https://github.com/pola-rs/polars/issues/30029), fixed on main 2026-10-20 by [PR #30056](https://github.com/pola-rs/polars/pull/30056), one multi-file scan for such a union);
  and a dbt-polars fix for a composite-key merge that built one pyiceberg predicate per row
  ([dbt-polars#45](https://github.com/datamindedbe/dbt-polars/issues/45), run from a fork with
  [PR #46](https://github.com/datamindedbe/dbt-polars/pull/46) until [PR #49](https://github.com/datamindedbe/dbt-polars/pull/49) fixed it in 0.5.0). The MERGE is
  dbt-polars', not Polars': overwrite the matched keys and append, in one pyiceberg commit.
- **The best ETL engine by mean.** It streams CSV through `sink_batches` into pyiceberg and loads
  1000 files in ~471 s on average (455–480 s), against DuckDB's ~497 s (414–561 s). That was
  2.0.0-rc.2. The ETL runs the PyPI release, not the main build the query suites use.

## LakeSail

- **Its table cache caches listings, not tables.** `table_cache_type` / `table_cache_ttl_secs`
  cache the *list of tables in a namespace*, consulted by `list_tables` only. The docs say "table
  listing cache", and the bench misread the name.
  - The two calls a query makes, `get_table` and `begin_table_access`, go straight to the REST
    provider, which calls `loadTable` every time (`sail-catalog/src/provider/cache.rs:314`,
    `sail-catalog-iceberg/src/provider.rs:1434` at v0.7.1).
  - The logs show it: every statement emits one `advertises vended storage credentials` warning
    per table it touches.
  - Consequences:
    - a 1.5–3 s floor under Q11, Q16 and Q22 at SF=10, where the caching engines answer in under
      a second;
    - a `loadTable` that stalls lands in whatever statement runs next, which caused one 20–25 s
      stall per warm pass on a different query each time, back when there was a warm pass.
  - Filed as [lakehq/sail#2629](https://github.com/lakehq/sail/issues/2629).
  - A fork patch that cached loaded tables made TPC-H SF=10 19% faster cold. PR #2639 was
    closed. Fork CI showed that a cache the write path can reach feeds stale tables to
    `INSERT OVERWRITE` and CTAS, and gives UPDATE/DELETE/MERGE commit conflicts.
- **Its memory pool is unbounded by default, so it never spills.** At TPC-H SF=30 the runner was
  OOM-killed 46 s into Q18, after Q1–Q17 had run fine. Now a 10 GiB `fair` pool
  (`runtime.memory_pool.*`), plus sort-merge joins past half the pool, and it completes TPC-H up
  to SF=100 (see "Past memory" above).
  - An earlier guess, `SAIL_EXECUTION__MEMORY_LIMIT`, is not a real key. Sail validates its
    config strictly and refused to start.
- **TPC-DS at SF=10: 90/99 cold.**
  - The parser rejects the spec's double-quoted aliases (`AS "order count"`, 8 statements).
  - Q71 fails with "Physical input schema should be the same", an aggregate over a UNION ALL of
    joins on Iceberg tables ([lakehq/sail#2642](https://github.com/lakehq/sail/issues/2642)).
  - The warm pass then lost 42 statements to `400 Bad Request` once the token baked into its
    environment expired.
  - It was dropped from TPC-DS and kept in TPC-H and the ETL.
- **0.7.2 (DataFusion 55) made TPC-DS 37% faster.** SF=10 cold, run 36648458503 (not
  published): 91/99 in 1,458 s. On the 90 statements both versions answer, 2,289 s became 1,444 s. 74 of them got
  more than 20% faster, and the scan-bound ones by 3–7× (Q39 65→9 s, Q21 66→9 s, Q37 68→10 s).
  4 got more than 20% slower (Q59 21→44 s, Q63 20→35 s, Q79 21→35 s, Q24 29→39 s).
  - Q71 passes (9,669 rows), so #2642 is fixed by the DataFusion upgrade.
  - The 8 double-quoted aliases still fail. Sail's parser has an `allow_double_quote_identifier`
    switch, but its analyzer always builds `ParserOptions::default()`, which leaves it off.
    `spark.sql.ansi.doubleQuotedIdentifiers` appears in Sail's config list but never reaches the
    parser. `bench/tpch/queries.py` hands Sail those aliases in backticks, which gives the same
    column names.
  - TPC-H SF=10 did not move: 221 s, inside 0.7.1's 118–236 s spread. Every statement still
    reloads its tables (#2629), and Q22 absorbed a 23 s loadTable stall.
- **Back in TPC-DS since 2026-09-30, with the aliases backticked.** SF=10 is 99/99 in 1,632 s (run
  36652684303). It restarts on a fresh token when the old one runs low (523b429); before that,
  SF=30 and SF=60 lost half their statements to `400` from the catalog. SF=60 then stops at Q72:
  "The used disk space during the spilling process has exceeded the allowable limit" of 64 GB
  (run 36860897295). SF=100 stops at its first query, Q64: "Resources exhausted", the 10 GiB
  `fair` pool (run 38025112678).
- **A main build did not help.** Sail main (lakehq/sail@ac5bcace64) adds zstd spill files
  (`runtime.temporary_files.compression`). With them, SF=60 Q72 did not fail on the 64 GB cap; it
  ran past the 900 s limit instead (run 38115933551). The bench went back to the 0.7.2 release
  and does not run Sail main builds.
- **Its ETL table has a `filename` column.** `input_file_name()` (lakehq/sail#2571, in 0.7.3)
  filled all 13,876,896 rows from 100 CSVs (ETL run 39236853021, on main 151a417d5d).
- **Every leg runs the PyPI release since 0.7.3 (2026-10-30).** It holds all the main builds had:
  v0.7.3 is 38 commits past c3bcbdcbe6, the last build the bench pinned, and 0 behind.
- **0.8.0 (2026-12-08) is on every leg**, after main builds from 2026-11-12.
- **Late materialization made it slower.** `SAIL_PARQUET__PUSHDOWN_FILTERS` should help Q6, Q12
  and Q19 most, and they came out the worst of four runs (5.9 s, 6.3 s, 7.2 s). Over object
  storage the row-filter pass costs extra range requests.

## Daft: in the ETL, not in the query suites

- **It runs 16 of 22 TPC-H queries** at 0.7.25
  ([Eventual-Inc/Daft#7532](https://github.com/Eventual-Inc/Daft/issues/7532)):

  | Q | failure |
  |---|---|
  | 1, 9 | `Cannot infer supertypes for multiply/subtract`: `Decimal[38,4] × Decimal[23,2]` wants precision 61, and Daft's ceiling is 38 |
  | 8, 14 | `if_true and if_false ... Decimal[38,4] and literal#Int64`: the same coercion gap, inside a `CASE` |
  | 11 | `Unsupported join type: CrossJoin(None)` |
  | 22 | `` `SUBSTRING(expr [FROM start] [FOR len])` syntax`` |

  Correlated subqueries, `EXISTS`, `IN (SELECT …)` and CTEs all work. The blocker is decimal
  arithmetic: `l_extendedprice * (1 - l_discount)` overflows where every other engine widens or
  falls back to float. Rewriting six queries isn't a benchmark, and casting to double would change
  what every other engine computes.

  The maintainers asked for one issue per failure. Q1 and Q9 are
  [Eventual-Inc/Daft#7601](https://github.com/Eventual-Inc/Daft/issues/7601), Q8 and Q14 are
  [Eventual-Inc/Daft#7602](https://github.com/Eventual-Inc/Daft/issues/7602). Q11 and Q22 are fixed by
  [Eventual-Inc/Daft#7573](https://github.com/Eventual-Inc/Daft/pull/7573) (`CROSS JOIN`) and
  [Eventual-Inc/Daft#7577](https://github.com/Eventual-Inc/Daft/pull/7577) (`SUBSTRING`), both in
  v0.8.0-rc.1 (2026-11-03). #7601 and #7602 are still open, so 4 of 22 still fail and Daft stays
  ETL-only.
- **It rejects backticks outright**: "Daft only supports delimited identifiers with
  double-quotes". That failed all 22 queries at first and looked like a total dialect failure
  until the error was read. Hence the third `IDENT_STYLE`, `quoted`.
- **It can't address OneLake with `abfss://`.** `parse_azure_uri` only honours
  `container@host` when the host ends in `.dfs.core.windows.net`. On
  `onelake.dfs.fabric.microsoft.com` it takes the host as the container, and OneLake answers
  `400 FriendlyNameSupportDisabled`. The fix,
  [Eventual-Inc/Daft#7533](https://github.com/Eventual-Inc/Daft/pull/7533), is in 0.8.0rc1.
  The ETL runs that release candidate from PyPI (nightly.daft.ai deletes old wheels) and reads and
  writes `abfss://` like every other engine; before, it went through `az://` paths.

## pandas: in the ETL only

- **No SQL**, so no TPC-H or TPC-DS. In the ETL it reads and transforms; pyiceberg writes, in one
  append (one commit), the same way as Polars.
- **`read_csv` takes one file**: no glob, no list. The engine loops over the files in Python and
  sets `filename` by hand for each one.
- **The default C parser is one thread.** `read_csv(engine="pyarrow")` is pandas' own option for a
  multithreaded parse, and it fails on these files: pandas does not pass `names` to Arrow, so Arrow
  takes the column count from the first data row. A DISPATCHLOAD file starts with 25-field rows,
  the 53-field DUNIT rows count as bad lines, and the rename fails with `Length mismatch: Expected
  axis has 25 elements, new values have 53` (run 38108045089). Same on the nightly main build.
  Filed: [pandas-dev/pandas#71034](https://github.com/pandas-dev/pandas/issues/71034). pandas
  marked it as an Arrow limitation: passing `names` to Arrow does not help, because Arrow fails on
  any row shorter than `column_names`, and `invalid_row_handler` can only skip or error. Filed in
  Arrow: [apache/arrow#53290](https://github.com/apache/arrow/issues/53290), an option to pad short
  rows with nulls (an earlier request, #27832, was closed as stale). The bench runs the C parser.
- **A thread pool, for pandas only.** Every other engine parallelises its own read. For pandas the
  bench reads 4 files at once on a Python thread pool (the C tokenizer releases the GIL). Each
  worker filters, types and converts its chunks to Arrow; pyiceberg drains them in one append.

## DataFusion Comet: rejected on `abfss://`

Comet was evaluated as a native execution plugin for Spark and rejected. The two things you'd
expect to stop it don't:
- Spark 4.1 *is* supported (`comet-spark-spark4.1_2.13:1.0.0`).
- Its native Iceberg reader *is* on by default and documented for REST catalogs.

Storage stops it. In `CometScanRule.scala`:

```scala
private val icebergReadableSchemes: Set[String] = Set("file", "s3", "s3a", "gs", "oss")
```

- **No `abfss`, deliberately.** Comet's storage factory has no Azure arm, so admitting it would
  turn a clean JVM fallback into a native error. OneLake scans would run on the JVM exactly as
  without Comet, while Comet held off-heap memory out of 16 GB.
- **It would also break the credential path.** Native scans bypass Hadoop's ABFS driver and
  rebuild auth in Rust from a fixed allowlist of `fs.azure.*` keys. The custom token provider
  (`WorkloadIdentityTokenProvider`) would never be called. The account is derived from the first
  host label, so OneLake's host is outside its tested URL shape anyway.
- **Revisit when `abfss` appears in the native read list.** Filed as
  [apache/datafusion-comet#6058](https://github.com/apache/datafusion-comet/issues/6058).
  Since PR #6065 (merged 2026-10-07, after 1.1.0) the JVM set is no longer written by hand. It is
  loaded from `builtin_storage_schemes` in `native/core/src/execution/operators/iceberg_common.rs`.
  On 2026-10-11 the read list there is `file`, `gs`, `oss`, `s3`, `s3a`. PR #6059 (Azure auth
  through Hadoop) is for the native Parquet scan, not the Iceberg scan.
- **Rechecked 2026-11-03, Comet 1.2.0 and main.** The read list is unchanged, and the test
  `unlisted_schemes_are_rejected_for_both_modes` asserts `abfs`/`abfss` are rejected. Native
  Iceberg writes are new, on `file`, `memory`, `gs`, `s3`, `s3a` only. The Azure backend itself
  exists: Comet builds iceberg-rust's `OpenDalStorageFactory::Azdls` (feature `opendal-azdls`),
  but `storage_factory_for` has no arm that uses it.

## DataFusion: no Iceberg in Python

Reviewed on paper (2026-10-10, rechecked 2026-10-11), no CI run. DataFusion fails on its Iceberg support, not on Azure.
- **datafusion-python has no Iceberg.** There is no catalog, no scan and no write. Writes have been
  an open request since 2025 ([apache/datafusion-python#1097](https://github.com/apache/datafusion-python/issues/1097)).
- **The only pip route is gone.** pyiceberg-core's `IcebergDataFusionTable` loaded a table from its
  metadata location into a read-only iceberg-rust `StaticTable`. Upstream removed it from main on
  2026-09-03 ([apache/iceberg-rust#3036](https://github.com/apache/iceberg-rust/issues/3036),
  PR #3143). The reason given: it ran a second Iceberg implementation behind a PyIceberg `Table`.
  The 0.11.0 release candidate (v0.11.0-rc.2, vote open in #3034) was cut before that PR, so
  0.11.0 still has it. It is built against DataFusion 54 and needs the same major on the Python
  side. datafusion 54.1 is current on PyPI, so the two match. They stop matching when
  datafusion-python 55 ships (55.0.0-rc1 is tagged). It is still read-only, and it is gone after 0.11.
- **Writing would not be DataFusion.** The only option is pyiceberg appending DataFusion's Arrow
  output, which tests pyiceberg's writer, not the engine's (condition 3).
- **Azure would have worked.** pyiceberg-core 0.10.1 and later ship iceberg-rust's `opendal-azdls`, and
  `adls.sas-token` is the path Databend's fork proved on OneLake. The Files section is reachable
  through `object_store.MicrosoftAzure(bearer_token=..., use_fabric_endpoint=True)`.
- **Already covered.** The DataFusion core is in the bench through LakeSail.
- **The table provider moved to its own Apache project.** The DataFusion integration left
  iceberg-rust main and now lives in [apache/datafusion-iceberg](https://github.com/apache/datafusion-iceberg)
  (created 2026-09-09, on DataFusion 55.1). It reads, and it writes through `INSERT INTO` with a
  catalog provider. On 2026-10-11 it is Rust only: no Python binding, no release (#31), and open
  wrong-result bugs in filter pushdown (#36, #40, #44).
- **Revisit when** datafusion-python can load that provider with writes, or the project ships a
  Python package.

## Apache Doris: Iceberg yes, raw `abfss://` files no

Tried on 4.1.4.1 (2026-10-10, run 38040822572), not added.

- **Iceberg on OneLake works.** Attach, read, TPC-H SF=10 22/22, and an Iceberg write that
  pyiceberg reads back. The storage credential is workload identity, set as raw
  `fs.azure.account.*` keys on the catalog (`WorkloadIdentityTokenProvider`), with no client
  secret.
- **It needed one JVM setting.** The FE and BE images run JDK 17, which crashed on the runner's
  cgroup v2 ("anyController is null", run 38040345248). `JAVA_TOOL_OPTIONS=-XX:-UseContainerSupport`
  fixed it. On 4.1.3 the BE crashed (SIGSEGV) on the first data read; on 4.1.4.1 it did not.
- **Raw files in `Files/` cannot be read.** The Iceberg path has OneLake code: `LocationPath`
  sends OneLake `abfss://` paths to the BE's hadoop-azure reader. The file table functions do
  not:
  - `hdfs()` uses that same reader, but accepts only `hdfs`, `viewfs` and `jfs` paths:
    "Unsupported schema: abfss". On master the list is `hdfs`, `viewfs`.
  - `s3()` / `file()` on Azure take only an account key, which OneLake does not have. OAuth2 is
    refused: "only supported for iceberg rest catalog".
- **No workaround.** Reading each file over https with `http()` was tried and dropped: it is not
  `abfss` support.
- **apache/doris#68103 will not fix it.** It moves Azure to native credentials but keeps OneLake
  on the Hadoop path.
- **Revisit when** a file table function reads OneLake `abfss://`. Filed as
  [apache/doris#68877](https://github.com/apache/doris/issues/68877).

## StarRocks

In the bench since 2026-09-26, after passing the `candidate engine` workflow
(`.github/scripts/candidate_engine.py`) on `starrocks/allin1-ubuntu:4.1-latest` (4.1.4 then, 4.1.6
now), Apache-2.0. It completes TPC-H up to SF=300 (3,943 s, run 36322413606). It is a server, not a pip install: a
Java front end and a C++ back end in one container, driven over the MySQL protocol. Run
36222032188 passes all three requirements: 22/22 TPC-H at SF=10 (~75 s total in the probe, one
run, not the bench harness), OneLake Iceberg and `Files/csv` reads, and a CTAS that pyiceberg reads
back. It took six runs; four of the failures were probe mistakes, and each looked like a
StarRocks limitation until the error was read closely.

- **The catalog attaches with the bearer alone, but storage doesn't follow.**
  `"iceberg.catalog.security"="oauth2"` + `"iceberg.catalog.oauth2.token"` lists the namespaces,
  with or without `vended-credentials-enabled`. Every data read still failed: whatever OneLake
  vends never reaches StarRocks' hadoop-azure reader, which falls back to SharedKey and reports
  `fs.azure.account.key` null for `onelake.dfs.fabric.microsoft.com` (run 36214160572).
- **Never `azure.adls2.storage_account`.** StarRocks turns it into
  `<account>.dfs.core.windows.net` (`AzureStorageCloudCredential`), so `"onelake"` configures the
  wrong host. pyiceberg avoids the same trap with `adls.account-host`. Leave it empty, and either:
  - **workload identity**, the one that works: `azure.adls2.oauth2_token_file` +
    `oauth2_tenant_id` + `oauth2_client_id` become hadoop's `WorkloadIdentityTokenProvider`, the
    same path Spark-OSS uses. The GitHub OIDC assertion is written to a file, mounted into the
    container, and rewritten every 4 minutes; or
  - a SAS scoped to OneLake's host with `azure.adls2.endpoint` (not needed once workload identity
    passed).
- **Bare `VARCHAR` is VARCHAR(1).** Reading the ragged AEMO CSV with `FILES(... "schema" ...)`
  and a bare `VARCHAR` per column, every value longer than one character loaded as NULL:
  `D` and `1` survived, `DUNIT` and every timestamp did not, so the DUNIT filter matched 0 rows
  where Python's `csv` module finds 138,240. It looked like a column-name bug (`UNIT`), then like
  a padding bug, until the raw fields were printed. Declared as `STRING`, the read matches Python
  exactly: 138,240 rows, sum(TOTALCLEARED) 5,317,923.8173.
- **Ragged CSV is fine once typed right.** The explicit `schema` (4.1.2+) with
  `"fill_mismatch_column_with"="null"` NULL-pads short rows. Default inference fails on these files
  ("Schema column count: 120 doesn't match source value column count: 10").
- **Q22's `SUBSTRING(x FROM 1 FOR 2)` doesn't parse.** `sql/tpch.sql` now uses the comma form,
  `SUBSTRING(x, 1, 2)`, which every bench engine also runs (smoke run 36219112326).
- **OneLake wants the table location.** CTAS works with
  `PROPERTIES ("location"="<base>/Tables/<ns>/<table>")`, as pyiceberg and Spark also have to pass.
- **The lakehouse has no SF=1 TPC-H** (CH0010 and up); the first run failed on that alone.
- **The ETL is one `FILES()` scan over all N files, with no `filename` column.** `FILES()` can't
  expose the source path: `columns_from_path` only reads `key=value` folders, and `path_column`
  is an open PR ([StarRocks#66975](https://github.com/StarRocks/starrocks/pull/66975)). The first
  version gave each file its own `FILES()` scan with the name as a literal, UNION ALL'd. That
  doesn't scale: every branch is a plan fragment holding its buffers until the statement ends,
  even under the phased scheduler. At 1000 files the BE grew ~1.5 GB every 30 s to 11.9 GB and
  was killed (run 36231764513). The uncapped run before it took the whole runner down (exit 143,
  run 36230293425), which is why the container is now capped at 15 GB.
- **TPC-DS SF=10: 94/99 at first** (run 36230441153). Q1 and Q5 hit the 3 s planning cap
  (below, now lifted). The other three are StarRocks bugs. `grouping()` in ORDER BY is rejected,
  which failed Q70 and Q86
  ([StarRocks#79806](https://github.com/StarRocks/starrocks/issues/79806)). Trino rejects it too,
  so the bench now writes it the standard way, by the select list's name (`portable()` in
  `bench/tpcds/rewrite.py`, e2e0dda), and both queries run. Q49 was our SQL, not StarRocks
  ([StarRocks#79807](https://github.com/StarRocks/starrocks/issues/79807) was filed in error):
  the subquery was aliased `CATALOG` and referenced as `catalog`, and StarRocks, like ClickHouse,
  keeps alias case. Fixed in cbe2fe3; SF=10 is 99/99 since (run 39345232960), and SF=100 is
  99/99 in 1,969 s on 4.1.7 (run 41605497471).
- **Three defaults were costing it.** Spill is off (`enable_spill`), which lost TPC-H SF=100
  Q18/Q21. Parallelism is half the cores (`pipeline_dop` 0 means 2 on 4 vCPU; the Iceberg sink
  gets 1). Planning is capped at 3 s (`new_planner_optimize_timeout`), and the first query on a
  table loads its Iceberg metadata inside that window: TPC-DS lost Q1 and Q5.

## Trino

In the bench since 2026-09-28, on `trinodb/trino:483`. It is a server, like StarRocks: one JVM
that is both coordinator and worker, driven over Trino's HTTP protocol (`bench/trino.py`).

- **Reading OneLake took three settings**, each found by a failed candidate run:
  - The REST catalog takes the bearer as a fixed `oauth2.token`, which cannot be refreshed. The
    bench re-creates the catalog on a fresh bearer when the old one runs low, as for StarRocks.
  - Trino folds names to lower case, and OneLake's namespaces are `CH0010`.
    `case-insensitive-name-matching` maps them back.
  - `azure.endpoint=fabric.microsoft.com`. Without it no data file opens: "Location does not
    match configured Azure endpoint" (run 36326766643). The catalog attaches and lists either way.
- **Storage auth refreshes by itself.** The native Azure filesystem uses the Azure SDK's default
  credential, which reads the GitHub OIDC assertion from a file the bench rewrites every 4
  minutes.
- **It finishes TPC-DS at every scale.** SF=10 in 632 s, SF=30 in 1,311 s, SF=60 in 2,471 s, and
  SF=100 in 4,018 s (run 38016641812). At SF=100 that is ahead of Gluten (4,768 s); only Polars is
  faster (1,167 s).
- **TPC-H stops at SF=100 Q18** with `EXCEEDED_LOCAL_MEMORY_LIMIT` (run 36374585642). The join's
  build side held 6.76 GB and asked for 3.4 GB more, past the 9 GB per-query cap. Two changes
  were tried: spill from half the pool, then more heap headroom. SF=100 got slower (1,717 s
  against 1,295 s), Q18 still failed, and one try took the JVM down with `OutOfMemoryError`. Both
  were reverted (be73bef): no per-query tuning. It completes SF=60 in 827 s.
- **Memory:** a 15 GB container, a 12 GB heap, 9 GB per query, 2 GB headroom, spill on (off by
  default in Trino).
- **Its file cache is off by default.** It is on here, sized like Velox's: half the free disk. The
  first TPC-H SF=10 run went without it by mistake and was dropped (9b95326).
- **TPC-DS needed standard SQL.** It ran 89/99 at SF=1 on its first smoke. The ten failures were
  the query text, not Trino: bare date literals compared with dates, date + integer, and
  `grouping()` in ORDER BY. `portable()` in `bench/tpcds/rewrite.py` writes them the standard way
  for every engine (e2e0dda).
- **ETL:** a Hive external table over `Files/csv`, then one `INSERT ... SELECT` into the Iceberg
  table, one commit (c8bb84b). 1000 files in 892 s.

## Two writers, one new key

Writer B commits a key between an engine's read and its commit, and the engine's MERGE is about to
insert the same key (`race_merge`, `bench/capability/race.py`, run 52123695667, 2026-12-27).

- **Safe:** Spark, Sail, DuckDB (at all three isolation settings) and Polars SQL are refused with a
  409 and leave B's row. Iceblood runs the MERGE again and keeps one row.
- **pyiceberg 0.12.0's `upsert` writes the key twice.** Its retry replays the insert without matching
  again: [iceberg-python#4194](https://github.com/apache/iceberg-python/issues/4194), not fixed on main
  on 2026-12-27; the fix is [PR #4392](https://github.com/apache/iceberg-python/pull/4392).
- **dbt-polars is safe** although it commits through pyiceberg: it uses the overwrite producer, which
  checks for added files on a retry, not `upsert`. Checked locally with 0.7.0's own merge function on
  pyiceberg main, not on OneLake.
- chDB and Databend have no MERGE on Iceberg.

## Interop: every engine reads every engine's tables

Eight writers, two small tables each, values compared (`interop.py`, run 52124159568, 2026-12-27).
Spark, Polars, Sail, chDB, Iceblood and pyiceberg read all 16. The 10 failures are two readers':

- **Databend cannot read a table after ADD COLUMN** (7 tables): `Field extra (file ID 6) does not exist
  in the Parquet file`. A file older than the column should read as null. Same on v1.2.980-nightly:
  [databend#21623](https://github.com/databendlabs/databend/issues/21623).
- **DuckDB refuses Databend's tables** (2): `negative 'last-partition-id'`, what a table created with no
  partition spec gets on OneLake, as Sail's did (lakehq/sail#3124). Sail 0.8.0's now read.
- **DuckDB refuses chDB's table partitioned by a DATE** (1): `Unimplemented type for cast (INTEGER ->
  DATE)` on the manifest. Six other readers take it.

## Parquet for Power BI: every writer's defaults, and its best settings

Direct Lake loads each Parquet row group as one segment, and
[prefers 1M to 16M rows](https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-understand-storage)
in each. It maps a Parquet dictionary straight to its own, where plain values are encoded again at load.
`parquet_layout.py` has seven engines write TPC-DS `store_sales` at SF10 (28.8M rows, 23 columns) with
their defaults and with their best settings, sorted by date, and grades the footers (run 52845630926,
Databend run 52847924605, 2026-12-30). The rules come from
[direct-lake-parquet-layout](https://djouallah.github.io/direct-lake-parquet-layout/writers.html).

| Engine | Default: row groups | Columns with a dictionary | Tuned: row groups | Columns with a dictionary | What is left |
|---|---|---|---|---|---|
| Spark | 12 of 2.4M | 15 of 23 | 8 of 3.6M | 23 | nothing |
| LakeSail | 28 of 1.0M | 23 | 29 of 1.0M | 23 | no way past 1,048,576 rows |
| chDB | 29 of 1.0M | 17 | 8 of 4.6M | 23 | nothing |
| DuckDB | 22 of 1.4M | 16 | 6 of 5.0M | 22 | its limit on distinct values is not a table property |
| Databend | 444 of 65,536 | 23 | 513 of 71,000 | 23 | no Parquet settings: one file per block |
| Polars | 238 of 122,880 | 10 | 7 of 3.9M | 11 | decimals stay plain, no `encoding_stats` |
| Iceblood | 125 of 262,144 | 10 | 112 of 258,000 | 12 | both limits are fixed |

A column counts when every row group has it as a dictionary. No default passes every check.
**What this does not show:** no Power BI query was run. The files have the right shape; how fast they
load was measured in the other repository, not here.

- **A dictionary needs a declaration.** Direct Lake trusts `encoding_stats` in the footer, not the pages.
  Every engine writes it except Polars, so Polars' dictionaries go unproven.
- **`ORDER BY` in the statement is not always in the files.** DuckDB's threads each wrote a sorted share
  of the whole range of dates, so all 8 row groups overlapped (`SET threads = 1` fixes it). LakeSail's
  `CREATE TABLE AS ... ORDER BY` lost the order; `WRITE ORDERED BY` on the table keeps it (run 52837246700).
- **Spark's adaptive execution splits the sort.** It wrote 50 files of 0.5M rows. Set the number of
  shuffle partitions to rows / 4M instead.
- **Spark needs more than a larger dictionary.** parquet-java gives a dictionary up if it hasn't paid off
  on the first page, so the recipe raises the page size and its row limit too. All 23 columns keep theirs
  with it; the settings were not tried one by one.
- **Databend cannot trade its way out.** `max_block_size = 690000` gives 53 row groups but costs 9 columns
  their dictionary. Larger blocks fail on OneLake: a file with a second row group is a second write, and
  `OneShotWriter doesn't support multiple write` (run 52843310073).
- **Iceblood:** row groups end at 262,144 rows whatever `write.parquet.row-group-size-bytes` says
  ([iceblood#1908](https://github.com/nicosuave/iceblood/issues/1908)), and a column with more than 65,536
  distinct values gets no dictionary ([iceblood#1909](https://github.com/nicosuave/iceblood/issues/1909)).
  `COPY` with `ROW_GROUP_SIZE 5000000`, then `add_files`, gets 7 row groups, but only 9 columns with a
  dictionary: larger groups have more distinct values.
- **Polars'** plain decimals are [polars#28467](https://github.com/pola-rs/polars/issues/28467).

The recipes. `dt` is the column that reports filter on.

```sql
-- Spark. Partitions = rows / 4M.
SET spark.sql.adaptive.enabled = false;
SET spark.sql.shuffle.partitions = 8;
CREATE TABLE t (...) USING iceberg TBLPROPERTIES (
  'write.parquet.row-group-size-bytes' = '1073741824', 'write.target-file-size-bytes' = '1073741824',
  'write.parquet.dict-size-bytes' = '67108864', 'write.parquet.page-size-bytes' = '67108864',
  'write.parquet.page-row-limit' = '16000000');
INSERT INTO t SELECT * FROM src ORDER BY dt;

-- LakeSail
CREATE TABLE t (...) USING iceberg TBLPROPERTIES (
  'write.parquet.row-group-size-bytes' = '1073741824', 'write.target-file-size-bytes' = '1073741824',
  'write.parquet.dict-size-bytes' = '33554432');
ALTER TABLE t WRITE ORDERED BY dt;
INSERT INTO t SELECT * FROM src ORDER BY dt;

-- chDB
SET output_format_parquet_row_group_size = 5000000;
SET output_format_parquet_row_group_size_bytes = 2147483648;
SET output_format_parquet_max_dictionary_size = 33554432;
CREATE TABLE t AS SELECT * FROM src ORDER BY dt;

-- DuckDB
SET threads = 1;
CREATE TABLE t WITH (
  'write.parquet.row-group-size' = '5000000', 'write.parquet.row-group-size-bytes' = '1073741824',
  'write.target-file-size-bytes' = '1073741824', 'write.parquet.page-size-bytes' = '1048576')
AS SELECT * FROM src ORDER BY dt;

-- Iceblood, as far as it goes
CREATE TABLE t WITH (
  'write.target-file-size-bytes' = '1073741824', 'write.parquet.dict-size-bytes' = '33554432',
  'iceblood.parquet.delta-encodings' = 'false')
AS SELECT * FROM src ORDER BY dt;

-- Databend
CREATE TABLE t ENGINE = ICEBERG AS SELECT * FROM src ORDER BY dt;
```

```python
# Polars
pl.scan_iceberg(src).sort("dt").sink_iceberg(
    "ns.t", mode="append", create_if_not_exists=True, catalog=catalog, row_group_size=5_000_000
)
```

## Raw CSVs from a file list: Hive's symlink manifest, or a log of paths

A folder of raw CSVs is usually read with a glob, which lists the folder whatever the filter is.
Hive's answer is the symlink manifest (`SymlinkTextInputFormat`): each partition folder holds a text
file naming the partition's files. The other answer is a table of paths, such as the workload's
`csv_raw_archive_log.parquet`. `hive_capability.yml` asks both of seven engines, on OneLake.

- **Only Spark and Iceblood read a symlink manifest, and Spark's default is a trap.** A partitioned symlink table
  returns no rows and no error (Spark 4.2.1, run 52284260174). Hive's format reports splits of length
  0 and Spark drops empty splits. SPARK-40815 fixed that for the table's own format, but
  `HadoopTableReader` reads a partition with the format the partition recorded.
  `spark.hadoopRDD.ignoreEmptySplits=false` brings the rows back (run 52286557780).
- **DuckDB's `hive_scan` (glue extension) has no manifest option.** Asked for in
  [duckdb-aws-glue#37](https://github.com/duckdb/duckdb-aws-glue/issues/37).
- **Iceblood reads the manifests since 0.4.2**, with `CREATE TABLE ... WITH (input_format = 'symlink')`
  ([iceblood#1809](https://github.com/nicosuave/iceblood/issues/1809)). A filter on `dt` leaves the other
  days' files closed (run 52730075071, on main 814433c0cd, which 0.4.2 contains).
- **chDB takes the file list from a subquery in the same statement**, inside `url()`, and so does
  Iceblood 0.4.2 in `read_csv` (run 52472482671, on main 7902e12e9f). DuckDB and Iceblood 0.3.0 need a
  `SET VARIABLE` first; Spark and Databend build the statement and `EXECUTE
  IMMEDIATE` it. Polars and LakeSail have neither, so Python or Jinja has to supply the list; Polars
  takes it as a bound parameter, `read_csv($files)`. Filed: [polars#31869](https://github.com/pola-rs/polars/issues/31869)
  and [iceblood#1700](https://github.com/nicosuave/iceblood/issues/1700), a list from a subquery.
- **Spark and LakeSail make a table of a folder of CSVs**, with `CREATE TABLE ... USING csv LOCATION`
  (run 52301182904). Both filter on a `dt=` folder without opening the others, and `DROP TABLE` leaves
  the files. LakeSail is the easier one: Spark returns no row of a partitioned folder until
  `MSCK REPAIR TABLE`, and keeps the list of files it first read, so it misses a new file (run
  52304771432). The Hive form, `CREATE EXTERNAL TABLE ... STORED AS TEXTFILE`, reads it; so should
  `REFRESH TABLE`, by Spark's documentation, not run here. DuckDB has the syntax in its glue
  extension and refuses it outside a Glue catalog. chDB's `ENGINE = URL` takes files by name; with a
  `*` it returns no rows, because OneLake serves no index page to list from (run 52302856076).
- **A named table over a folder of CSVs, with no catalog**, is asked for in
  [polars#31870](https://github.com/pola-rs/polars/issues/31870) and
  [iceblood#1701](https://github.com/nicosuave/iceblood/issues/1701):
  `CREATE TABLE ... PARTITIONED BY (dt) WITH (format = 'csv', location = '...')`, which DuckDB's glue
  extension has for Glue catalogs only. Iceblood 0.3.0 accepts it, ignores both options and returns
  an empty table (run 52299407660). A view over `read_csv` cannot be queried there either,
  [iceblood#1702](https://github.com/nicosuave/iceblood/issues/1702).
  Iceblood reads it on OneLake since main f667643a6c (run 52607357136), in 0.4.2: before, a bare folder was
  read as one empty file ([iceblood#1742](https://github.com/nicosuave/iceblood/issues/1742)). A filter
  on `dt` still fails when a CSV of another day is corrupt, so it opens files of other days.
- **Iceblood main 7902e12e9f took OneLake's folders for orphan files**, the same confusion; 0.4.2 does
  not. `remove_orphan_files` listed the table's `/data` and `/metadata` folders once they were three days
  old, and failed with a 409 because OneLake does not delete a folder that is not empty (run
  52477272103). Listings leave folders out since [iceblood#1767](https://github.com/nicosuave/iceblood/pull/1767):
  on 0.4.2 the call succeeds and the orphan file is gone (run 52779229747).
- **A filter on the file name skips the other files' rows, not the files.** Iceblood (0.3.0 and main)
  and DuckDB 2.0.1 open every listed file to detect its CSV format first, so one that is not valid CSV
  fails the query even when the filter leaves it out (run 52475000193). Their yes in the Hive grid was
  read before the probe spoiled files that way.
- **Databend stays on v1.2.968 here.** Later nightlies refuse an Azure location without an account
  key, which OneLake does not have. The opt-in is an open PR,
  [databend#21604](https://github.com/databendlabs/databend/pull/21604). The ETL reads its CSVs the
  same way.
- **What this cannot show.** OneLake does not expose an engine's requests, so no cell says "never
  lists the folder". A file that is in the folder but in no manifest or log shows what was read, and
  corrupting or deleting the other files shows what was opened. Corrupting is the fairer test:
  DuckDB, Iceblood and Databend check that every listed file exists, even the ones a filter skips.

## dbt beyond `merge`: snapshots, microbatch, schema changes

`dbt_features/` on the workload's five targets, two passes a feature, each table checked through
pyiceberg (runs 52127361217, 52130538403 and 52131478398, 2026-12-27).

| Adapter | Snapshots | Microbatch | `append_new_columns` | `sync_all_columns` |
|---|---|---|---|---|
| dbt-duckdb, dbt-iceblood | yes | yes | yes | no: OneLake 400 |
| dbt-polars | yes | yes | yes | **duplicate key** |
| dbt-spark on Gluten | no: no views | yes | yes | no: not in the adapter |
| dbt-spark on Sail | no: no views | no | yes | no: not in the adapter |

- **dbt-polars 0.7.0 duplicates keys when `sync_all_columns` removes a column.** `_apply_schema_change`
  writes the old rows plus the new ones and returns before the merge, so a key in both is there twice,
  and dbt reports success. Without a removed column the merge runs as usual. Filed:
  [dbt-polars#121](https://github.com/datamindedbe/dbt-polars/issues/121).
- **dbt-spark's snapshot needs a catalog with views.** Its staging relation is a view in the default
  catalog, and OneLake's Iceberg catalog has none. The first run works, the second fails.
- **`sync_all_columns` on DuckDB and Iceblood** adds one column and drops another; OneLake answers
  `400 Malformed request`. Each change alone works (the Iceberg support grid).
- **Sail's microbatch:** dbt-spark sends `INSERT OVERWRITE TABLE ... PARTITION (d)`, which Sail does not
  support. Its first batch, a create, works.

## The dbt workload test (the In production tab)

**Now (2026-12-27):** it runs once a day (03:23 UTC, all five legs), never resets, lands up to 360
new daily AEMO files a run, and each engine folds up to 360 of them into its own tables, which only
grow. The two legs that wrote Delta (duckrun, dbt-polars on Delta) were removed: writes are Iceberg
only, and Delta stays as the read grid. Iceblood's extra half-hourly batches
(2026-12-26) were removed once it had caught up.
The parity grade and the decimals job were removed once the last-decimal differences were
understood and filed (below). A runner that dies uploads nothing; the publish step keeps that
engine on the page as "died", with its last good run.

**Batch size: what each engine does with N files a run** (15.6 GB runner; peak RSS during `dbt build`):

| Engine | Largest good batch | What failed above it |
|---|---|---|
| Spark (Gluten) | 360 (1,025 s, 9.4 GB; run 39403578519) | not the batch: `fct_summary`'s shuffle write failed with `[errno 122] Disk quota exceeded` at 360 and at 100 (39458720133 to 39524954142). `/tmp` has a quota; the shuffle now goes to `/mnt` (`SPARK_LOCAL_DIRS`), as DuckDB's spill did |
| DuckDB | 360 with the TEMP VIEW batch (1,396 s, 12.9 GB; 39427985965) | TEMP TABLE batch: the runner died at 100 (39382816547); at 360 the spill write was refused, EDQUOT (39403578519) |
| Trino | 100 (13.8 GB; 39396351158) | 360: `EXCEEDED_LOCAL_MEMORY_LIMIT`, its 9 GB per-query cap; the MERGE's `HashBuilderOperator` held 8.66 GB of the batch |
| Polars | 75 (12.7 GB; 39396351158), now 50 after the runner died at 75 (39493139124) | 360: "spilled data exceeded the out-of-core disk budget" -- over 64 GB of spill (POLARS_OOC_DISK_BUDGET_MB, default 64 GB at the pinned commit; now 100 GB) |

- **A prune predicate only prunes on a column whose manifest bounds are exact, and string bounds
  are not.** Each merge's `ON` clause carried `DEST.file IN (<this batch's files>)`
  (`workload/macros/merge_prune.sql`), meant to keep the target side the size of the batch. It
  pruned nothing, on any engine, from the start:
  - **How pruning works.** An engine picks the parquet files to read from the manifest: the min
    and max of every column in every data file. It skips a file whose range can't hold the
    predicate's values, before opening it.
  - **Iceberg writers truncate string bounds to 16 characters.** `write.metadata.metrics.default`
    is `truncate(16)` when unset: the Iceberg Java default (Spark, Gluten), and Sail's
    `MetricsMode::Truncate(16)` (`sail-iceberg/src/operations/write/metrics.rs`). Every AEMO name
    starts `PUBLIC_DAILY_20…`, so every data file's `file` range is
    `PUBLIC_DAILY_202`…`PUBLIC_DAILY_203`. Every file "may match" every batch, so every merge read
    the whole target.
  - **How it showed.** Sail's MERGE full-joins every row of the candidate files against the batch,
    then sorts them by data-file path. Its spill grew with the table, not the batch: 12.7, 14.2,
    20.9, 57.3 GB, then 64.1 GB on a 50-file batch over 79M rows. That run failed with
    "Resources exhausted … ExternalSorterMerge" (39712751864). The others paid in time, unseen.
  - **The fix prunes on a column whose bounds are exact.** `merge_prune` now adds
    `DEST.DATE IN (<the batch's distinct DATEs>)`. Date bounds are never truncated. A
    `BETWEEN MIN AND MAX` came first and only half-worked: fct_scada still took 725 s and
    spilled 47.7 GB (39728758589). A batch is the newest unfolded files, today's file plus the
    backfill's oldest edge, so its range spans every date already folded. With the distinct
    dates, Sail's fct_scada took 168 s, spilled 13.3 GB and peaked at 6.7 GB RSS
    (39735439145), against a failure at 65.5 GB on `file` alone (39723305966).
    It changes no result: `DATE` is `CAST(SETTLEMENTDATE AS DATE)`, `SETTLEMENTDATE` is a key
    column, and the same SQL writes target and batch, so any target row that can match has a batch
    row's `DATE`. The range comes from the batch's rows, not the file names, so a file holding a
    full day plus the next day to 04:00 is covered. That overlap only means an adjacent batch's
    files at the edge are read too. It works on the files already written, so no reset.
  - **Rule:** a key prefix shared across all values (names, URLs, paths) makes a useless prune
    column. Prune on a date, a number, or a partition column. Setting
    `write.metadata.metrics.column.<col> = 'full'` fixes only files written afterwards.
- **An empty batch merged against the whole table, 2026-10-24.** With no batch rows, merge_prune
  had no values and added no predicate, so a run with nothing to fold still joined the batch
  against every target row. Sail's fct_scada caught up in run 40047700842 (3,154 files, 386M
  rows); every run after that failed it past 90 GB of spill (40050741886 to 40073150402). Gluten
  and Trino paid it in time (Trino: `MERGE (0 rows)` in 23–58 s). An empty batch now runs a
  no-op instead of the MERGE: nothing to write, no commit, nothing to race.
- **Every run rewrote rows it did not change.** Trino's merge messages: dim_duid `MERGE (690
  rows)` on every run, fct_summary ~411,000 rows even when no new file was folded (run
  39913866873). Every matched row was an UPDATE to the values it already had. dim_duid now sends
  only `EXCEPT` the stored rows, fct_summary only rows unequal to the stored ones on (date, time,
  DUID, mw, price); same table, a fraction of the writes. The spark tree also resolved each fact's
  file list twice (one `NOT IN` over the whole fact per pre-hook); it is one hook now.
- **The tests left the hourly build, 2026-10-24.** As in analytics-as-code, they run once a
  day in table maintenance: one reader runs the same tests against every leg's tables
  (`workload_test.py`, `WORKLOAD_LEG` in generate_schema_name). DuckDB until 2026-11-28, on the
  Iceberg legs only; since then stock Spark 4.1, the reference reader, with Iceberg's REST catalog
  and Delta's catalog in one session (`bench/workload/spark_reader.py`), so the Delta legs are
  tested too. DuckDB 2.0.1 refused every Sail table: OneLake writes `last-partition-id: -1` for a
  createTable with no partition-spec, which is how Sail creates an unpartitioned table
  (lakehq/sail#3124). Rows, files processed and
  SUM(mw) stay hourly; files behind is its own query now
  (`macros/files_behind.sql`), no longer the files-processed tests' warning count.
- **A table the catalog lists but cannot load stops the whole leg, 2026-12-23.** Gluten's compaction
  of `dbt_gluten_mart.fct_summary` had its commit refused ("requirements failed"), the retry got
  `400 Malformed request`, and every load of the table failed after that, from Spark and pyiceberg
  (51450298016). Why OneLake got there is not known. dbt-spark's `SHOW TABLE EXTENDED` loads every
  table in the schema, so no model was built from 12-24 to 12-27. Dropping only that table worked
  (`workload.yml` with `engines=gluten`, `reset=true`, `reset_tables=gluten.fct_summary`; an empty
  `reset_tables` drops every Iceberg leg's tables). It was rebuilt from the facts in the same run
  (246 s, 4.5 GB; 52076712647), and a compaction from 65 to 14 files then passed (52077749314).
  Still open: OneLake refuses Gluten's `expire_snapshots` with the same 400, on the first table
  since 12-07 and on every table with history since 12-11.
- **The leg's peak memory is often a test, not a merge.** Run 40050741886, caught-up legs:
  fct_scada's merge took 6.6 s on DuckDB, 30 s on Gluten, 67 s on Trino, while Trino's
  `assert_fct_scada_grain` (GROUP BY on four columns over 386M rows) took 1,053 s of its 1,431 s
  build. The part JSON now records `peak_rss_mb` and `spill_mb` per dbt node.
- **fct_summary pruned on literal dates, 2026-10-23.** Its rebuild dates were an `IN (subquery)`,
  which Iceberg cannot plan with, so every run read all of fct_scada and fct_price: 332 s on
  DuckDB, 300 s on Gluten, 459 s on Sail with nothing new to fold, against 43 s on Trino, whose
  dynamic filtering prunes at run time. The dates now run first and go in as DATE literals
  (`workload/macros/date_literals.sql`) on both facts. A full rebuild then took less than the old
  incremental run (run 39952876729: DuckDB 194 s, Gluten 161 s, Sail 114 s).
- **Grain test on a hash.** `assert_fct_scada_grain` groups 386M rows on a four-column key. On
  DuckDB, a GROUP BY on one 64-bit hash first, exact only for colliding hashes, took it from
  168 s to 23 s. Spark gained nothing and Trino got slower (705 to 971 s): kept on DuckDB only.
- **A full fct_summary rebuild killed the Polars runner** on main 4426a548fd (exit 143, run
  39952876729, 296M fct_scada rows), which predates the #30185/#30186 join fixes. On main
  34e7970e37 the same full rebuild passed: 110 s, 127M rows from 320M fct_scada rows, 12.4 GB
  peak for the build (run 39969240873). Both fixes are upstream; nothing new to report.
- **The batch was thought to be the cost.** With the target pruned, what grows with N is staging
  the batch. Before the DATE prune the target side grew with the table, so the batch sizes in the
  table above were measured against an unpruned merge.
- **dbt stages the batch before the MERGE, and the adapters differ.** dbt-core's incremental recipe
  (dbt-duckdb, dbt-trino) runs the model into a temp relation, reads its columns, then merges from
  it. dbt-spark uses a temp VIEW (Spark SQL has no session temp tables), so its MERGE streams the
  CSVs and Spark writes only shuffle files to disk. That is why Spark held 360 files at 9.4 GB.
- **A DuckDB TEMP TABLE is uncompressed, in memory and in its spill.** TEMP objects live in the
  in-memory `temp` catalog whatever the main database is; `COMPRESS` exists only as an ATTACH option
  for an in-memory database, not for TEMP. Measured on 20M rows under a 300 MB cap: TEMP TABLE + MERGE
  spilled 813 MiB (12 s), TEMP VIEW + MERGE spilled nothing (28 s); the same rows as a regular table
  are 203 MiB compressed. `workload/macros/duckdb_temp_view.sql` stages every temporary SQL
  relation on DuckDB as a TEMP VIEW. The cost is time: the view is evaluated twice (merge filter,
  then MERGE), so Spark beat DuckDB at 360 files (1,025 s vs 1,396 s).
- **Dead ends:** a scratch DuckDB file for the batch fails -- one transaction may write only one
  attached database, and dbt-duckdb creates the batch and merges in one transaction (39412999718).
  `/mnt` on the runner is a directory on the same volume as `/`, not a second disk.
- **DuckDB `memory_limit`** is 9 GB and `temp_directory` is set once at connect (profiles.yml
  `config_options`): the default 80% of RAM left no room for the rest of the process, and an
  on-run-start `SET temp_directory` broke `dbt retry` ("Cannot switch temporary directory").
- **DuckDB 2.0 dev, 2026-10-20 (`2.0.0.dev2610192346`, alpha49003):** the Python relational API was
  rewritten (duckdb-python #697, lazy relations compiled to one SQL query). `con.sql(...).fetchone()`
  is gone (`fetchall()`, or DB-API `con.execute(...).fetchone()`), and a connection with a partly
  read result refuses other work until it is finished. dbt-duckdb's incremental merge runs on it.

**History:**

`workload.yml` runs the fabric-dbt-examples project (`workload/`, source commit in
`workload/SOURCE`) on three Iceberg legs: dbt-duckdb, dbt-polars, and dbt-spark on Gluten/Velox.
Every build is incremental, merges included; the `reset` input only drops the legs' tables once,
so they share one history. First all-green run:
[39339429096](https://github.com/djouallah/lakehouse_benchmark/actions/runs/39339429096)
(2026-10-20). All three legs built 8/8 models and passed 42/42 tests, and `fct_summary` has
3,082,967 rows on every leg. Parity passed against gluten.

- **OneLake has no staged create.** dbt-spark builds tables with `create or replace table ... as`,
  which Spark sends as `SparkCatalog.stageCreateOrReplace`. OneLake answers `400 Malformed
  request`. `workload/macros/gluten_create_table_as.sql` does `CREATE TABLE (cols) USING iceberg`
  plus `INSERT` instead.
- **`parquet.\`<path>\`` fails when the Iceberg REST catalog is Spark's default.** Spark first
  asks the catalog for a table named after the path. OneLake answers with 400 instead of "no such
  table", so Spark never falls back to reading the file. The gluten leg reads the archive log
  through a `USING parquet` temp view instead.
- **Trino joined as the fourth leg** (dbt-trino 1.10, run
  [39343538354](https://github.com/djouallah/lakehouse_benchmark/actions/runs/39343538354)). It
  reads the CSVs and the archive log through Hive EXTERNAL tables, as the Trino ETL does, and has
  no views and no rename (`views_enabled: false`, `on_table_exists: drop`). It lands within 1e-13
  of Spark on the sums: its DOUBLE to DECIMAL cast breaks ties like Spark's.
- The In production tab (it was the Scorecard) reads `docs/data/workload.json`. The bar is three
  checks: dbt runs the project, the source file name is kept, the tables are Iceberg. Same result
  and build time are shown, the time as a bonus.
- **dbt-polars tests need `azure/login`.** They read through pyiceberg's ADLS FileIO with no
  credential, which falls back to azure-identity's default chain.

### dbt on Sail

The fifth leg (2026-10-22), first run as a probe: dbt-spark `method: session` on Sail's in-process
Spark Connect server (pysail main, a tmp_sail_main.yml build), its own tree copied from the gluten
one, into `dbt_sail_*`, 10 files a run. First green run (probe, main 151a417d5d), 10 files a model:
[39692966782](https://github.com/djouallah/lakehouse_benchmark/actions/runs/39692966782),
6/6 models and 39/39 tests (6 warns, the same ones the legs have), every merge incremental,
283 s, 5.6 GB peak RSS, 9.1 GB spilled. What it took, each on the `sail` target only:

- **`SPARK_REMOTE`.** dbt-spark calls `SparkSession.builder.enableHiveSupport().getOrCreate()`
  per statement; under pyspark-client that needs the Connect URL, then returns the live session.
- **The csv view.** Sail refuses a row shorter or longer than the schema ("incorrect number of
  fields for line 291, expected 53 got 120"); Spark's PERMISSIVE nulls it. `allowTruncatedRows`
  plus 140 padded STRING columns, as the Trino leg and the Sail ETL do; the stage takes the
  record's columns by name. Since 0.7.3 a short row is PERMISSIVE by default
  ([sail#2877](https://github.com/lakehq/sail/pull/2877)), and `allowTruncatedRows` is gone; the
  padding stays for a long row, on Gluten too: the spark tree has no
  Sail-only SQL since 2026-11-01.
- **`TRY_CAST` in the record filter.** Sail's CAST raises on the files' own header row
  ("Cannot cast string 'SCADAVALUE' to value of Float64 type"); Spark's gives NULL.
- **Dialect:** `GROUP BY 1, 2, 3`, not `GROUP BY ALL`,
  which Sail reads as a column named ALL (fct_summary and the five grain tests;
  [lakehq/sail#2836](https://github.com/lakehq/sail/issues/2836)).
- **`string_view`.** `SELECT DISTINCT file` over dbt's temp view came back as Arrow string_view,
  which the Connect client cannot convert, with pyspark-client 4.2.0 and 4.1.1 alike; a
  `CAST(file AS STRING)` around it in merge_prune worked. The trigger is `DISTINCT` over `substring_index`
  (parse_filename), on any source: [lakehq/sail#2835](https://github.com/lakehq/sail/issues/2835).
  Fixed by [lakehq/sail#2837](https://github.com/lakehq/sail/pull/2837) (2026-10-22); main
  d219a98598 runs without the cast, which is gone.
- **`DESCRIBE x`** without `TABLE` failed on main 151a417d5d; fixed by lakehq/sail#2812, the
  leg's main acfa37959f runs it (repro run 39698528654), so that branch is gone.
- **Joins:** sort-merge, which spills (`WorkloadConfig.estimated_gib`). With hash joins the runner
  died in fct_scada's merge (39690698607). Sort-merge cannot key on a UTC timestamp
  ([apache/datafusion#26003](https://github.com/apache/datafusion/issues/26003)), so
  fct_summary joins the interval on `CAST(SETTLEMENTDATE AS BIGINT)`.
- **Spill on /mnt** (`TMPDIR`): `/tmp`'s quota stopped fct_scada's merge, as it did Spark and DuckDB.
- **No `NOT IN` over a big table.** fct_summary's `s.DATE NOT IN (SELECT DISTINCT date FROM this)`
  stayed a hash anti join with prefer_hash_join off, and its build side grew with fct_scada until
  it ran out of the 10 GB pool: "Failed to allocate additional 18.8 MB for HashJoinInput with 4.8 GB
  already allocated" ([39865545715](https://github.com/djouallah/lakehouse_benchmark/actions/runs/39865545715),
  2026-10-22, 50 files). Rewritten as the distinct dates `EXCEPT` the target's, so the join sees
  a few thousand rows. The result is the same: date is never null.

Not known yet: the batch it holds as the tables grow. 10 files spilled 9 GB.

### Why the decimals differ in the last place

`fct_summary` casts a DOUBLE to `DECIMAL(18,4)`. AEMO publishes SCADA and prices with up to five
decimals, so about 2.7% of rows are a tie at the fourth decimal, like `96.07385` or `0.08545`.
Each engine breaks that tie its own way. Read row by row (decimals job of run 39339429096, 3.08M
rows):

| leg | how it rounds the tie | rows off Spark |
|---|---|---|
| Spark (gluten) | HALF_UP on the double's shortest text (`BigDecimal(Double.toString)`), so `96.07385` becomes `96.0739` and `-38.11185` becomes `-38.1119`: every tie goes away from zero | baseline |
| DuckDB | `x * 10^4` as a double, then half away from zero. Where that multiply lands just below .5, it rounds down: `96.07385` becomes `96.0738`, while `0.08545` becomes `0.0855` | 6,716 mw (5,936 low) |
| Polars | `(x * 10^4).round_ties_even()` (`crates/polars-compute/src/decimal.rs`, which says "TODO: correctly rounded result. This rounds multiple times"). The ties go to even, so about half go down. Even a double just ABOVE the tie rounds down: `71.47265000000000157` becomes `71.4726`, and `203.99725000000000819` becomes `203.9972` | 85,090 mw (78,286 low) |

Every differing row is off by exactly 0.0001. No leg truncates, and the logic is the same on
every leg. Polars sums lower because ties-to-even sends about half the ties down, where Spark
sends them all up. Neither DuckDB nor Polars rounds the double's exact value correctly in every
case: both multiply first. A model that wants the same last digit on every engine should not go
through DOUBLE: it should cast the source text to `DECIMAL(18,5)`, which holds AEMO's values
exactly, or round explicitly before the cast. Filed, both reproduced on the current releases
(Polars 2.0.0, DuckDB 1.5.6): [polars#30074](https://github.com/pola-rs/polars/issues/30074)
and [duckdb#27503](https://github.com/duckdb/duckdb/issues/27503). DuckDB's is related to
#16563, which is closed as completed.

**Fixed 2026-10-23 by the type, not the rounding:** `fct_summary`'s mw and price are
`DECIMAL(18,5)` on every engine. AEMO's five decimals fit, so the cast from DOUBLE is exact and
nothing rounds. `DECIMAL(18,4)` came with the vendored project and had no reason here. Each
leg's `fct_summary` was dropped once to take the new type.
