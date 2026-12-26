{#-- The parquet archive log download_aemo.py writes: one row per landed source file.
     Every engine reads this same file (models/sources.yml). --#}
{%- macro get_archive_log_path() -%}
{{ get_root_path() ~ '/csv_raw_archive_log.parquet' }}
{%- endmacro -%}

{# dbt-iceblood doesn't expand dbt-duckdb's external_location metadata. #}
{% macro source(source_name, table_name) %}
  {%- set relation = builtins.source(source_name, table_name) -%}
  {%- if target.type == 'iceblood' and source_name == 'landing' and table_name == 'csv_raw_archive_log' -%}
    {{ return("read_parquet('" ~ get_archive_log_path() ~ "')") }}
  {%- endif -%}
  {{ return(relation) }}
{% endmacro %}
