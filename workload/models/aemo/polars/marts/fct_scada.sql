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
     DataFusion's 100 GB disk cap. Reaches the merge from dbt-polars #74 on. The pool does not
     make the merge spill: delta-rs plans `source FULL JOIN target` with the SOURCE (the whole
     batch) as the hash join's build side, and DataFusion's hash join build cannot spill
     (apache/datafusion#24768). Its 4 partitions together fill the pool: "Resources exhausted ...
     HashJoinInput[0] with 1535.6 MB ... fair(pool_size: 6.0 GB)" at 50 files (46383280229), about
     120 MB of build memory per file; 3 GiB failed at 100 files (46370095182), 12 GiB took the
     runner to 15 GB, killed (46380272367): the adapter keeps the collected batch alive while the
     join copies it. The batch is what has to fit: workload.yml, 25 files every 2 hours. --#}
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
