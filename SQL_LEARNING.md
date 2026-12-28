# What can SQL say?

Speed is one way to compare engines. This is another: how much of a data engineer's job can be
written in SQL alone, before Python or Jinja has to write the SQL. 21 small probes on made-up rows,
run on local files in CI ([run](https://github.com/djouallah/lakehouse_benchmark/actions/runs/52280822030), 2026-12-28).

- **native**: the SQL says it directly.
- **workaround**: possible, by a detour. The detour is in the probe file.
- **no**: every form we tried failed. If you know one that works, add a `TRY` to the probe file.

| Need | DuckDB 2.0.1 | Spark 4.3.0 | Polars 2.2.0 |
|---|---|---|---|
| **Names from a variable** | | | |
| Read from a schema | native | native | no |
| Write to a schema | workaround | native | no |
| Create a schema | workaround | native | no |
| `SELECT` from a table | native | native | no |
| `INSERT` into a table | workaround | native | no |
| `MERGE` into a table | workaround | native | no |
| `CREATE` and `DROP` a table | workaround | native | no |
| Select a column | native | native | native |
| Run any statement built as text | workaround | native | no |
| **Functions** | | | |
| Take a table, return a table | native | workaround | workaround |
| Generic `dedup(table, key)` | native | workaround | workaround |
| Pass a lambda to your own function | native | workaround | no |
| Pass a named function as a value | workaround | workaround | workaround |
| Return a function | workaround | workaround | no |
| **Columns as data** | | | |
| Read a CSV with a column list kept in a table | workaround | native | no |
| Cast only the columns a list names | native | workaround | no |
| `MERGE` without naming the columns | native | native | workaround |
| **Control** | | | |
| Create a table only `IF` a check holds | workaround | native | no |
| Loop over a list of tables | workaround | native | no |
| Stop when a check fails | native | native | workaround |
| Roll back two tables together | native | no | no |

## Learnings

**DuckDB and Spark are strong in opposite places.** Spark has the control: `IDENTIFIER()`,
`EXECUTE IMMEDIATE`, `IF` and `FOR`. DuckDB has the composition: a macro can take a table, a column
name or a lambda. Neither has both.

**DuckDB can be dynamic when it reads, not when it writes.** `query_table()` takes a computed name in
`FROM`, but no `INSERT`, `MERGE`, `CREATE` or `DROP` does. `SET schema = getvariable('env')` covers
the dev or prod case, for tables in one schema.

**DuckDB has a hidden `EXECUTE IMMEDIATE`.** `COPY` writes the generated SQL to `schema.sql`, and
`IMPORT DATABASE` runs it. It covers every dynamic write, `IF` and loops, all in SQL. It is a hack:
it needs a folder it can write to, and nobody would guess it from reading the script.

**In Spark, a function cannot use its parameter as a table name.** `IDENTIFIER()` wants a constant, and
a parameter is not one. The way around is a function that returns the query as text, which
`EXECUTE IMMEDIATE` runs. That is what a Jinja macro does.

**No engine has functions as values.** None can return a function, or take one by its name. DuckDB
takes a lambda as an argument, and that is as far as it goes. The workarounds pass text around.

**Polars SQL is a query language, not a scripting one.** Its parameters are values and come from
Python, so a table name cannot be one. Names, loops and conditions are Python's job there.

**The dbt connection.** The needs that are not native are what Jinja is used for: names,
loops, conditions and reusable functions. On Spark, SQL now covers most of the first three.
Reusable functions are the gap that is left.

## Limits

- The tables are DuckDB's own, Delta on Spark, and a local Iceberg catalog on Polars. Nothing here was
  tried on OneLake.
- Spark's transactions: `BEGIN ATOMIC` is documented by Databricks; open-source Spark 4.3 refuses it.
- T-SQL is not here: the bench has no Fabric Warehouse connection.

## Run it

The probes are [`sql_probes/duckdb.sql`](sql_probes/duckdb.sql), [`spark.sql`](sql_probes/spark.sql)
and [`polars.sql`](sql_probes/polars.sql). A grade is never typed in: a `TRY` counts only when it
returns the rows it expects. Pushing a change to them runs the `sql probes` workflow, and the grid is
in the run's summary, with every error in the log.
