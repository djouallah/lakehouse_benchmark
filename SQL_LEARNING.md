# What can SQL say?

Speed is one way to compare engines. This is another: how much of a data engineer's job can be
written in SQL alone, before Python or Jinja has to write the SQL. The table below covers the original
24 probes on Iceberg tables in OneLake ([run](https://github.com/djouallah/lakehouse_benchmark/actions/runs/52782728427), 2026-12-30).
The live grid also tests inline transformations: infer typed fields from JSON text when a key
appears late (an explicit schema is a workaround), and linearly interpolate isolated NULL readings
within each unit. `FILL` uses elapsed minutes, not row positions. The `LAG`/`LEAD` calculation is
a workaround. Both must preserve all six original rows, including a measured zero, without adding rows.

Six more [shared SQL examples](sql_probes/transformations.sql) run unchanged across dialects:

- **Dynamic pivot and unpivot:** discover product categories or month columns without a fixed list.
  Repeated sales must sum and an absent category stays NULL. A generated SQL statement is a
  workaround, not a native dynamic pivot. Compare [DuckDB's `PIVOT`](https://duckdb.org/docs/stable/sql/statements/pivot)
  with [Snowflake's `ANY`](https://docs.snowflake.com/en/sql-reference/constructs/pivot).
- **Paired unpivot:** keep quantity and revenue together for each month, including zeroes,
  as in [Spark's multi-value `UNPIVOT`](https://spark.apache.org/docs/latest/sql-ref-syntax-qry-select-unpivot.html).
- **Union by name:** stack extracts with reordered columns and a new tax field. Keep duplicate
  rows and pad missing fields with NULL.
- **As-of join:** find the latest price at or before a sale for the same product. Keep sales before
  the first price. Try both `ASOF LEFT JOIN` and [Snowflake's `MATCH_CONDITION`](https://docs.snowflake.com/en/sql-reference/constructs/asof-join).
- **Click sessions:** [Spark's `session_window`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.functions.session_window.html)
  and SQL:2016 `MATCH_RECOGNIZE` both count as native. The pattern `A B*` starts with one click
  and accepts each next click less than 30 minutes after the previous one. Clicks at minutes
  0, 20 and 40 form one session; a lone click at minute 80 forms another.

The grid is the [SQL tab](https://djouallah.github.io/lakehouse_benchmark/#sql); hover a cell for how
it is done, or for the engine's error.

| | Native | Workaround | No |
|---|---:|---:|---:|
| Iceblood 0.4.2 | 21 | 3 | 0 |
| Spark 4.1.4 | 18 | 6 | 0 |
| DuckDB 2.0.1 | 10 | 12 | 2 |
| LakeSail 0.8.0 | 2 | 4 | 18 |
| Polars (main fb0949a5fa, 2026-12-21) | 2 | 6 | 16 |

- **Native**: the SQL says it directly.
- **Workaround**: possible, by a detour.
- **No**: every form we tried failed. If you know one that works, add a `TRY` to the probe file.

## Learnings

**Iceblood has the control and the composition.** 0.4.2 has Spark's `IDENTIFIER()` and
`EXECUTE IMMEDIATE`, and PostgreSQL's `DO` blocks with `IF`, `FOR`, `WHILE`, `EXIT` and `EXCEPTION`. Its macros,
like DuckDB's, take a table, a column name or a lambda, so a generic `dedup(table, key)` is one statement.
Spark has the control only, DuckDB the composition only.

**A loop that computes needs no script, a loop that writes does.** A recursive CTE computes until a
condition holds, on every engine but LakeSail. Spark and Iceblood can write in a loop, stop early and
carry on after an error (Spark 4.1 with an `EXIT` handler, it refuses a `CONTINUE` one). DuckDB can only
generate a fixed number of guarded statements and import them. Elsewhere an error is caught inside an
expression only, with `TRY()` or `TRY_CAST`.

**DuckDB can be dynamic when it reads, not when it writes.** `query_table()` takes a computed name in
`FROM`; no `INSERT`, `MERGE`, `CREATE` or `DROP` does. For dev and prod,
`SET schema = getvariable('env')` works.

**DuckDB has a hidden `EXECUTE IMMEDIATE`.** `COPY` writes the generated SQL to `schema.sql`, and
`IMPORT DATABASE` runs it. It is a hack: it needs a folder it can write to, and
nobody would guess it from reading the script.

**A catalog changes what the SQL can do.** On DuckDB, `CREATE MACRO` fails in an Iceberg catalog, which
cannot store functions: `CREATE TEMP MACRO` works. On Spark, OneLake refuses `CREATE TABLE AS`: create,
then insert.

**No engine has functions as values.** None returns a function. The workarounds pass the SQL around as
text, which is what a Jinja macro does.

**LakeSail runs Spark's queries, not yet its scripts.** Variables, `EXECUTE IMMEDIATE`, scripting and SQL
functions do not parse. `IDENTIFIER()` works in a query, with the name passed from Python.

**Polars SQL is a query language.** Table names, loops and conditions are Python's job there. A newer main,
157999dfbc, writes into a schema chosen with `USE` ([run](https://github.com/djouallah/lakehouse_benchmark/actions/runs/52615843359)); the pinned build does not.

**The dbt connection.** Jinja is used for names, loops, conditions and reusable functions. On Spark, SQL
covers the first three, and reusable functions are the gap that is left. On Iceblood it covers all four.

## Filed

- Iceblood: [#1698](https://github.com/nicosuave/iceblood/issues/1698), [#1699](https://github.com/nicosuave/iceblood/issues/1699) (both fixed); [#1743](https://github.com/nicosuave/iceblood/issues/1743) `EXECUTE IMMEDIATE`, [#1744](https://github.com/nicosuave/iceblood/issues/1744) `IDENTIFIER()` in writes, [#1745](https://github.com/nicosuave/iceblood/issues/1745) PostgreSQL's `DO` blocks for `IF`, loops and errors (all three in 0.4.2)
- Polars: [#31866](https://github.com/pola-rs/polars/issues/31866), [#31867](https://github.com/pola-rs/polars/issues/31867), [#31868](https://github.com/pola-rs/polars/issues/31868)
- LakeSail: [#3464](https://github.com/lakehq/sail/issues/3464), [#3465](https://github.com/lakehq/sail/issues/3465), [#3466](https://github.com/lakehq/sail/issues/3466), [#3467](https://github.com/lakehq/sail/issues/3467), [#3469](https://github.com/lakehq/sail/issues/3469); `IDENTIFIER()` in writes was already [#1444](https://github.com/lakehq/sail/issues/1444)

## Limits

- Spark is 4.1.4: Iceberg has no Spark 4.3 build. It runs without Iceberg's SQL extension here. With it,
  `CREATE FUNCTION` with a parameter fails with an empty `UnsupportedOperationException`.
- T-SQL is not here: the bench has no Fabric Warehouse connection.

## Run it

The probes are [`duckdb.sql`](sql_probes/duckdb.sql), which Iceblood is asked too,
[`spark.sql`](sql_probes/spark.sql), which LakeSail is asked too, and [`polars.sql`](sql_probes/polars.sql).
A grade is never typed in: a `TRY` counts only when it returns the rows it expects.

```bash
gh workflow run sql_probes.yml                    # a check, the grid in the run's summary
gh workflow run sql_probes.yml -f publish=true    # and the SQL tab
```
