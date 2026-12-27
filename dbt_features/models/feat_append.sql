{#-- The second pass adds `extra`. --#}
{% if target.type == 'spark' %}{{ config(file_format='iceberg') }}{% endif %}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    on_schema_change='append_new_columns'
) }}
{% if var('pass') | int == 1 %}
{{ feature_rows([['id', 'bigint'], ['v', 'bigint'], ['old', 'bigint']], [[1, 10, 100], [2, 20, 200]]) }}
{% else %}
{{ feature_rows([['id', 'bigint'], ['v', 'bigint'], ['old', 'bigint'], ['extra', 'bigint']],
                [[2, 21, 200, 5], [3, 30, 300, 5]]) }}
{% endif %}
