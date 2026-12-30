# Small Data Benchmark

**Which engines finish on 4 vCPU and 16 GB?** We run SQL and ETL against OneLake on GitHub-hosted runners. Keeping compute small exposes bad join orders, slow remote reads and what happens when data no longer fits in memory.

**[Compare the latest runs →](https://djouallah.github.io/lakehouse_benchmark/#read)**

TPC-H-like and TPC-DS-like results show cold query time at SF100, excluding setup. Only complete runs get a time. Completion doesn't prove the answers are correct, and engines may have run on different days or machines. [OSSIE](https://djouallah.github.io/lakehouse_benchmark/#sqlbi) separately checks 50 [dax-sql](https://djouallah.github.io/dax-sql/#benchmark) queries against DuckDB on SQLBI's Contoso V2 10M.

- **Choose an engine:** [Table support](https://djouallah.github.io/lakehouse_benchmark/#iceberg) · [Files for Power BI](https://djouallah.github.io/lakehouse_benchmark/#powerbi) · [SQL probes](SQL_LEARNING.md) · [CSV to Iceberg](https://djouallah.github.io/lakehouse_benchmark/#etl)
- **Understand a result:** [Findings](LEARNING.md) · [Query plans](https://djouallah.github.io/lakehouse_benchmark/#plans) · [Upstream bug reports](https://djouallah.github.io/lakehouse_benchmark/#reports)
- **Reproduce or contribute:** [Run your own fork](Agent.md) · [Published data](results/README.md) · [Add an engine](Agent.md#adding-an-engine)

[In production](https://djouallah.github.io/lakehouse_benchmark/#workload) is a daily dbt simulation, not a speed ranking. Each engine processes new AEMO files into growing Iceberg tables with its own tuned SQL and the same [merge key](LEARNING.md#two-writers-one-new-key). Compare files processed.

Separate historical experiment: [Local Delta Lake SF1 on AWS Graviton](docs/benchmarks/local-delta-sf1-graviton/README.md).
