{% snapshot snap_timestamp %}
{{ config(unique_key='id', strategy='timestamp', updated_at='updated_at') }}
{{ snapshot_rows() }}
{% endsnapshot %}
