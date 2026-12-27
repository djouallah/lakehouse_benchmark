{% snapshot snap_timestamp %}
{% if target.type == 'spark' %}{{ config(file_format='iceberg') }}{% endif %}
{{ config(unique_key='id', strategy='timestamp', updated_at='updated_at') }}
{{ snapshot_rows() }}
{% endsnapshot %}
