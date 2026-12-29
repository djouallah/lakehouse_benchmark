# Local Delta Lake SF1 on AWS Graviton

These are unaudited, TPC-H-derived measurements from a historical trial of three stacks reading local Delta Lake snapshots. The upstream performance scoreboard uses SF100 on OneLake Iceberg, and its Delta tab tracks capabilities. This supplement covers the local SF1 workload only.

## Results

| Session state | Iceblood + Delta Blood | DuckDB + Delta | delta-rs + DataFusion |
| --- | ---: | ---: | ---: |
| Fresh process | 4.349 s | 9.849 s | 8.853 s |
| Already-open session | 2.374 s | 4.620 s | 6.430 s |

Each total sums the 22 per-query wall-time medians. Iceblood had the lowest median on all 22 queries in each mode in this trial. The [per-query CSV](query-statistics.csv) reports the median, 25th percentile and 75th percentile in nanoseconds and the sample count for each full-suite case. The engine labels are `iceblood`, `duckdb` and `delta-rs`.

## Setup and timing

The trial used Ubuntu 24.04 AArch64 on a Graviton `c7g.xlarge`, with a common cgroup limit of four CPUs, 6 GiB of memory and zero swap. All three stacks read the same eight local read-only Delta snapshots (8,661,245 rows in total). The workload used the 22 upstream queries pinned at [`b66480c74dd84b979aef300172277d9b4d5529fd`](https://github.com/djouallah/lakehouse_benchmark/blob/b66480c74dd84b979aef300172277d9b4d5529fd/sql/tpch.sql).

The driver pre-read the data to warm the OS page cache and did not flush it between trials. Cache residency could vary. Each mode ran sequentially with one untimed preparation round and six measured rounds, balancing the six engine orders for each query (seed `20261226`). Each trial had its own worker and session.

- **Fresh process (`fresh-process`)** measures worker launch through Arrow table materialization in the caller, including engine startup, opening the referenced snapshots, planning, execution and result delivery.
- **Already-open session (`already-open`)** times the second execution of the same query in that trial's newly prepared session. The worker opens the snapshots and completes the first execution before timing starts. The clock starts at the second request and ends when the caller has materialized the Arrow table, so request dispatch, query planning or reuse of session state, execution and result delivery can all affect the result.

Wall times include process and Arrow IPC overhead within these boundaries. The common Q10 result compaction and IPC size check occur after engine result materialization and are included in every stack's wall time. The final timing transport change lacked independent code review.

## Software and qualification

The Iceblood engine was a private Delta Blood build at `d37b88dad6c23db04542b5943dbad4385e69d2db` on MIT-licensed Iceblood `f957a57f699d321d243e10ee6c9c202257911a1b`. The timing driver was pinned at `13c0f65f0b353adf0985db07529f106f4b046c4b` and the correctness tooling at `7f1dc871b6db536dd37822c934a1b7f1453ab87e`. The runtime used Python 3.12.13, PyArrow 25.0.1, DuckDB 1.4.0 with the Delta extension, and Python `deltalake` 1.7.0 with DataFusion 55.3.0. Inside the common cgroup, Iceblood used two workers, DuckDB used two threads and a 512 MB memory limit, and DataFusion used two target partitions and two workers per Tokio runtime. The historical Delta log statistics policy differs from the current Delta Blood default.

Both modes passed an untimed all-query correctness gate and a measured pilot on Q11, Q12 and Q21 before full-suite timing. All 792 full-suite measurements passed result checks, and the fixture stayed unchanged. The A/A calibration used the same Iceblood binary under both labels on Q11, Q12 and Q21, with three trials in each label order per query per mode. Across those three queries, the sum of medians for B relative to A was −0.10% fresh and +2.31% already open. Some open-session query medians differed by several percent depending on order. The calibration had no numerical equivalence margin and could miss effects shared by both labels.

The independently runnable historical private build and the fixture and qualification tooling needed for an exact reproduction are unavailable here. For a follow-up on this workload, pin the SQL, all eight read-only SF1 Delta snapshots, the engine builds and the harness. Check schemas and results for all 22 queries against a reference before timing. Record the resource limits, cache preparation, independent trial sessions, balanced order and the same caller-side timing boundaries.
