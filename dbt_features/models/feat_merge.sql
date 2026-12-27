{#-- The strategy the workload already runs on every target: if this fails, the setup is broken and
     nothing else here is an answer about the adapter. --#}
{% if target.type == 'spark' %}{{ config(file_format='iceberg') }}{% endif %}
{{ config(materialized='incremental', incremental_strategy='merge', unique_key='id') }}
{{ feature_rows([['id', 'bigint'], ['v', 'bigint']],
                [[1, 10], [2, 20]] if var('pass') | int == 1 else [[2, 21], [3, 30]]) }}
