## Small Data Benchmark
Most benchmarks are big data using big compute. Here we are testing small to medium data with small compute. The purpose is to stress test: spill to disk, bad join orders, being hard on engines. Adding more compute just hides the issues.



**[Interactive results →](https://djouallah.github.io/lakehouse_benchmark/)**

[Local Delta Lake SF1 on AWS Graviton](docs/benchmarks/local-delta-sf1-graviton/README.md) covers a separate historical run on local snapshots.

## In production

The In production tab is not a benchmark. It simulates a data engineer's job: once a day new AEMO files land, and each engine's dbt project folds them into its own Iceberg tables, which only grow. As in real life, each engine's SQL is tuned for that engine. The one fixed rule is that every engine writes with the same `merge` on the same key, so two runs that overlap cannot write a key twice: the one that loses the race is refused or merges again ([tested](LEARNING.md#two-writers-one-new-key)). Files processed is the indicator.

## What can SQL say?

Speed is not everything: [24 small probes](SQL_LEARNING.md) of what each engine can express in SQL alone, on OneLake (the SQL tab).

[OSSIE](https://djouallah.github.io/lakehouse_benchmark/#sqlbi), beside TPC-H and TPC-DS under [Complex read](https://djouallah.github.io/lakehouse_benchmark/#read), compares 50 [dax-sql](https://djouallah.github.io/dax-sql/#benchmark) queries on SQLBI's Contoso V2 10M.

## Adding an engine

A candidate engine must pass all three; the `candidate engine` workflow checks them:

1. **SQL**: it runs the TPC-H suite as SQL.
2. **Read from Azure**: it reads the OneLake Iceberg tables through the REST catalog, and raw files in the lakehouse Files section.
3. **Write Iceberg**: it creates and fills an Iceberg table through the same catalog.

Bonus:

- It finishes TPC-DS.
- It supports more Iceberg operations (the Iceberg support tab on the results page).

In the bench, with gaps:

- **[Iceblood](https://iceblood.org/)**: runs SQL and ETL on OneLake. `CREATE OR REPLACE TABLE AS` reports a concurrent writer on a fresh table ([#1291](https://github.com/nicosuave/iceblood/issues/1291)). Version 0.1.4 has neither `delta_scan` nor `read_delta` ([Delta read probe](https://github.com/djouallah/lakehouse_benchmark/actions/runs/51909834205)).
- **Daft**: ETL only; its SQL fails on decimal precision ([Daft#7532](https://github.com/Eventual-Inc/Daft/issues/7532), OneLake paths [Daft#7533](https://github.com/Eventual-Inc/Daft/pull/7533)).
- **pandas**: ETL only; no SQL engine, so no TPC-DS.
- **Databend**: runs Databend's nightly (`v1.2.979-nightly`, [`bench/databend.py`](bench/databend.py)); Azure reads ([databend#20590](https://github.com/databendlabs/databend/pull/20590)) and the decimal ([databend#20588](https://github.com/databendlabs/databend/issues/20588), fixed by [#20594](https://github.com/databendlabs/databend/pull/20594)) and `UNION ALL` ([databend#20732](https://github.com/databendlabs/databend/issues/20732)) fixes are in the nightlies, not in a stable release. Iceberg reads take a SAS because workload identity does not reach its Azure reader; it passes TPC-DS 99/99 at SF=10 and SF=30, while runs over one hour hit a cached-SAS bug ([databend#21264](https://github.com/databendlabs/databend/issues/21264)).
- **chDB**: not in default TPC-DS runs ([`bench/tpcds/config.py`](bench/tpcds/config.py)); 6 of 99 queries originally failed on ClickHouse issues — Q36 and Q66 ([ClickHouse#9715](https://github.com/ClickHouse/ClickHouse/issues/9715)), Q47 and Q57 ([ClickHouse#34697](https://github.com/ClickHouse/ClickHouse/issues/34697)), Q75 ([ClickHouse#106707](https://github.com/ClickHouse/ClickHouse/issues/106707)), and Q18 (`CAST(NULL AS decimal)`). With `cast_keep_nullable = 1`, `allow_lossy_numeric_supertype = 1`, and the `sql/tpcds.sql` alias/column adjustments, chDB 4.5.1 passes 99/99 at SF=10 and SF=30 and fails Q67 at SF=100.

Tried and not added:

- **Apache Doris**: reads and writes OneLake Iceberg, but can't read raw files in the lakehouse; its file functions take no `abfss://` path (condition 2, [#68877](https://github.com/apache/doris/issues/68877)).
- **Firebolt Core**: attaches the catalog, but only reads data from `s3://`, `gs://` or `file://`. It rejects OneLake's `abfss://` paths, and its `azure://` location takes no Azure token (condition 2; [firebolt-core#90](https://github.com/firebolt-db/firebolt-core/issues/90)).
- **DataFusion Comet**: its native Iceberg scan has no `abfss://`, so OneLake scans fall back to the JVM ([apache/datafusion-comet#6058](https://github.com/apache/datafusion-comet/issues/6058)) (condition 2).
- **DataFusion**: its Python package has no Iceberg support: no catalog, no scan, no write ([apache/datafusion-python#1097](https://github.com/apache/datafusion-python/issues/1097)). The Iceberg table provider, [apache/datafusion-iceberg](https://github.com/apache/datafusion-iceberg), reads and writes, but it is Rust only and has no release yet (conditions 2 and 3).
- **pg_lake** (3.5.3): has no catalog cache for read-only tables; every statement reloads the metadata, so the 25-row `nation` takes 4-5s.
