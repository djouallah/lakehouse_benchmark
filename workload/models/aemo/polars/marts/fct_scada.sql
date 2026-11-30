{#-- AEMO DUNIT record from the daily archive files: all 53 source columns.

     A merge on the natural key, as on every engine: dbt-polars overwrites the matched keys
     and appends, in one commit checked against the snapshot it read, so two runs cannot
     both insert a file. polars_pending_files() still picks only unprocessed files, so a
     normal run matches nothing and the merge is an append.

     The files are chosen at parse time -- dbt-polars has no SQL hooks -- by the same query
     the DuckDB pre-hooks run, NEWEST FIRST, capped at process_limit. See
     macros/polars_read_csv.sql. --#}
{%- set spec = aemo_spec('scada') -%}
{#-- On Delta, statistics on every column: the keys (file, SETTLEMENTDATE) sit past column 32,
     Delta's default delta.dataSkippingNumIndexedCols, so without this delta-rs' merge could not
     skip a target file by key range and joined each batch against the whole table (OOM at 100
     files, 2026-11-29; datamindedbe/dbt-polars#72). Set at table creation: takes a reset.
     max_spill_size gives delta-rs' merge a memory pool that spills (to TMPDIR, /mnt/delta_spill)
     instead of growing without limit -- what duckrun 0.5 set; max_temp_directory_size lifts
     DataFusion's 100 GB disk cap. Reaches the merge from dbt-polars #74 on. 6 GiB since
     2026-11-30: the hash join's build side does not spill, and at 3 GiB it ran out of its pool
     share at 100 files ("Resources exhausted ... fair(pool_size: 3.0 GB)", 46370095182) with the
     runner's RSS at 10.5 GB of 16; 6 GiB failed alike, the fair pool split 1.5 GB to each of
     the join's 4 partitions (46378593127), and 12 GiB took the runner to 15 GB, killed
     (46380272367): the batch is what has to shrink (workload.yml, 50 files every 2 hours). --#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=spec['unique_key'],
    write_options=({'delta_write_options': {'configuration': {'delta.dataSkippingNumIndexedCols': '-1'}},
                    'max_spill_size': 6 * 1024 ** 3,
                    'max_temp_directory_size': 80 * 1024 ** 3}
                   if target.name == 'polars_delta' else {})
) }}

-- depends_on: {{ source('landing', 'csv_raw_archive_log') }}
{%- set files = polars_pending_files(spec['source_type']) %}

{% if files is none or files | length > 0 %}
WITH staging AS (
  {{ polars_staging('scada', 'daily', files) }}
)

SELECT
  UNIT,
  DUID,
  {%- for name in aemo_cast_columns('scada') %}
  CAST({{ name }} AS DOUBLE) AS {{ name }},
  {%- endfor %}
  {{ parse_filename('filename') }} AS file,
  CAST(SETTLEMENTDATE AS TIMESTAMPTZ) AS SETTLEMENTDATE,
  CAST(CAST(SETTLEMENTDATE AS TIMESTAMPTZ) AS DATE) AS DATE,
  CAST(YEAR(CAST(SETTLEMENTDATE AS TIMESTAMPTZ)) AS INT) AS YEAR,
  {#-- Monthly partition key (YYYYMM), emitted on both daily facts by every engine. --#}
  CAST(YEAR(CAST(SETTLEMENTDATE AS TIMESTAMPTZ)) AS INT) * 100
    + CAST(MONTH(CAST(SETTLEMENTDATE AS TIMESTAMPTZ)) AS INT) AS month_key
FROM staging
{% else %}
-- No unprocessed files: an empty result keeps the existing data untouched.
SELECT * FROM {{ this }} WHERE FALSE
{% endif %}
