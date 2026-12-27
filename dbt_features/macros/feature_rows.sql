{% macro generate_schema_name(custom_schema_name, node) -%}
  dbtf_{{ target.name }}
{%- endmacro %}

{#-- Typed inline rows: `columns` is a list of [name, type], `rows` a list of value lists. --#}
{% macro feature_rows(columns, rows) -%}
  {%- for row in rows %}
  select
    {%- for name, type in columns %}
    {%- set value = row[loop.index0] %}
    cast({{ "'" ~ value ~ "'" if value is string else value }} as {{ 'varchar' if type == 'string' and target.type != 'spark' else type }}) as {{ name }}{{ ',' if not loop.last }}
    {%- endfor %}
  {{ 'union all' if not loop.last }}
  {%- endfor %}
{%- endmacro %}

{#-- The snapshots' source: id 1 changes in the second pass, id 2 does not. --#}
{% macro snapshot_rows() -%}
  {%- set first = var('pass') | int == 1 -%}
  {{ feature_rows(
      [['id', 'bigint'], ['v', 'string'], ['updated_at', 'timestamp']],
      [[1, 'old' if first else 'new', '2026-01-01 00:00:00' if first else '2026-01-02 00:00:00'],
       [2, 'same', '2026-01-01 00:00:00']]) }}
{%- endmacro %}
