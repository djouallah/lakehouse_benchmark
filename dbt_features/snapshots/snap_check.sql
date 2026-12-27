{% snapshot snap_check %}
{% if target.type == 'spark' %}{{ config(file_format='iceberg') }}{% endif %}
{{ config(unique_key='id', strategy='check', check_cols=['v']) }}
{{ snapshot_rows() }}
{% endsnapshot %}
