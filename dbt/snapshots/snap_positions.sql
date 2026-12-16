{% snapshot snap_positions %}
{{ config(target_schema='snapshots',
          unique_key="account_id || '-' || cusip",
          strategy='timestamp', updated_at='business_date') }}
select * from {{ ref('stg_positions') }}
{% endsnapshot %}
