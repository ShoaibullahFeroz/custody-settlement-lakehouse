{% snapshot snap_securities %}
{{ config(target_schema='snapshots', unique_key='cusip',
          strategy='check',
          check_cols=['ticker', 'asset_class', 'issuer', 'currency']) }}
select * from {{ ref('stg_securities') }}
{% endsnapshot %}
