{% snapshot snap_check %}
{{ config(unique_key='id', strategy='check', check_cols=['v']) }}
{{ snapshot_rows() }}
{% endsnapshot %}
