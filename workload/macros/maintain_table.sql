{#-- Table maintenance, each leg on its own engine: one step on one table.

        dbt run-operation maintain_table --target <engine> \
            --args '{schema: dbt_sail_landing, table: fct_price, step: compact, older_than: "2026-12-04 22:05:00"}'

     step: compact (to 128 MiB files), expire (snapshots older than `older_than`, the last one
     kept) or orphans (unreferenced files older than `older_than`). Trino takes the same age as a
     `retention` ('1d', '3d') instead of a timestamp. The statement is the one a user
     of that engine would write: Spark's Iceberg procedures on Gluten and Sail, Trino's ALTER TABLE
     EXECUTE, duckdb-iceberg's functions, Polars SQL's CALL. older_than is UTC.

     .github/scripts/workload_maintain_engine.py runs one step at a time, so a step the engine
     refuses is recorded with its error and the next step still runs. It counts what each step did
     from the catalog and the storage, never from what the engine returns. --#}
{% macro maintain_table(schema, table, step, older_than=none, retention=none) %}
  {%- if not execute -%}{{ return('') }}{%- endif -%}
  {%- if step not in ['compact', 'expire', 'orphans'] -%}
    {{ exceptions.raise_compiler_error('step must be compact, expire or orphans, not ' ~ step) }}
  {%- endif -%}
  {%- set statement = adapter.dispatch('maintenance_sql')(schema, table, step, older_than, retention) -%}
  {{ log('maintain_table: ' ~ statement, info=True) }}
  {%- do run_query(statement) -%}
{% endmacro %}

{#-- Gluten and Sail: dbt-spark, the OneLake REST catalog `onelake`. --#}
{% macro spark__maintenance_sql(schema, table, step, older_than, retention) %}
  {%- set name = "'" ~ schema ~ "." ~ table ~ "'" -%}
  {%- if step == 'compact' -%}
    CALL onelake.system.rewrite_data_files(table => {{ name }}, options => map('target-file-size-bytes', '134217728'))
  {%- elif step == 'expire' -%}
    CALL onelake.system.expire_snapshots(table => {{ name }}, older_than => TIMESTAMP '{{ older_than }}', retain_last => 1)
  {%- else -%}
    CALL onelake.system.remove_orphan_files(table => {{ name }}, older_than => TIMESTAMP '{{ older_than }}')
  {%- endif -%}
{% endmacro %}

{#-- Polars SQL: the same procedures, on the profile's catalog `onelake`. Not reached yet:
     dbt-polars refuses CALL (datamindedbe/dbt-polars#79), so workload_maintain_engine.py sends
     these statements through Polars' SQL until it is fixed. --#}
{% macro polars__maintenance_sql(schema, table, step, older_than, retention) %}
  {%- set name = "'" ~ schema ~ "." ~ table ~ "'" -%}
  {%- if step == 'compact' -%}
    CALL onelake.system.rewrite_data_files(table => {{ name }}, options => map('target-file-size-bytes', '134217728'))
  {%- elif step == 'expire' -%}
    CALL onelake.system.expire_snapshots(table => {{ name }}, older_than => TIMESTAMP '{{ older_than }}', retain_last => 1)
  {%- else -%}
    CALL onelake.system.remove_orphan_files(table => {{ name }}, older_than => TIMESTAMP '{{ older_than }}')
  {%- endif -%}
{% endmacro %}

{#-- Trino: ALTER TABLE EXECUTE takes a retention, not a timestamp. The catalog is attached with
     min-retention 1d / 3d for these (workload_maintain_engine.py); Trino's default is 7d. --#}
{% macro trino__maintenance_sql(schema, table, step, older_than, retention) %}
  {%- set name = 'onelake.' ~ schema ~ '.' ~ table -%}
  {%- if step == 'compact' -%}
    ALTER TABLE {{ name }} EXECUTE optimize(file_size_threshold => '128MB')
  {%- elif step == 'expire' -%}
    ALTER TABLE {{ name }} EXECUTE expire_snapshots(retention_threshold => '{{ retention }}')
  {%- else -%}
    ALTER TABLE {{ name }} EXECUTE remove_orphan_files(retention_threshold => '{{ retention }}')
  {%- endif -%}
{% endmacro %}

{#-- DuckDB: duckdb-iceberg's maintenance functions on the attached catalog `onelake`. --#}
{% macro duckdb__maintenance_sql(schema, table, step, older_than, retention) %}
  {%- set name = "'onelake." ~ schema ~ "." ~ table ~ "'" -%}
  {%- if step == 'compact' -%}
    CALL iceberg_rewrite_data_files({{ name }})
  {%- elif step == 'expire' -%}
    CALL iceberg_expire_snapshots(onelake.{{ schema }}.{{ table }}, older_than => TIMESTAMP '{{ older_than }}', retain_last => 1)
  {%- else -%}
    CALL iceberg_remove_orphan_files({{ name }}, older_than => TIMESTAMP '{{ older_than }}')
  {%- endif -%}
{% endmacro %}
