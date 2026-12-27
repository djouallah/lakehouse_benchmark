{#-- Three days in the first pass; the second re-runs one day, with every source value changed.
     The day is filtered here, not through an upstream model's event_time: the rows are inline.
     dbt-spark's microbatch is an INSERT OVERWRITE of partitions, so it needs partition_by. --#}
{% if target.type == 'spark' %}{{ config(file_format='iceberg') }}{% endif %}
{{ config(
    materialized='incremental',
    incremental_strategy='microbatch',
    event_time='day_at',
    batch_size='day',
    begin='2026-01-01',
    partition_by=['d'] if target.type == 'spark' else none
) }}
{%- set day = (model.batch.event_time_start | string)[:10] if model.batch else '2026-01-01' -%}
{%- set scale = 1 if var('pass') | int == 1 else 100 %}
select * from (
{{ feature_rows(
    [['id', 'bigint'], ['v', 'bigint'], ['day_at', 'timestamp'], ['d', 'date']],
    [[1, 1 * scale, '2026-01-01 06:00:00', '2026-01-01'],
     [2, 2 * scale, '2026-01-02 06:00:00', '2026-01-02'],
     [3, 3 * scale, '2026-01-03 06:00:00', '2026-01-03']]) }}
) as days
where d = cast('{{ day }}' as date)
