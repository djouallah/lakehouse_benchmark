{#-- The second pass adds `extra` and no longer has `old`. --#}
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    on_schema_change='sync_all_columns'
) }}
{% if var('pass') | int == 1 %}
{{ feature_rows([['id', 'bigint'], ['v', 'bigint'], ['old', 'bigint']], [[1, 10, 100], [2, 20, 200]]) }}
{% else %}
{{ feature_rows([['id', 'bigint'], ['v', 'bigint'], ['extra', 'bigint']], [[2, 21, 5], [3, 30, 5]]) }}
{% endif %}
