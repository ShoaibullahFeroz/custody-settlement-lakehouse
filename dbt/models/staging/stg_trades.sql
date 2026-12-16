-- One row per trade_id at its highest version; corrections supersede.
with ranked as (
    select *,
           row_number() over (partition by trade_id
                              order by version desc, ingested_at desc) as rn
    from {{ source('raw', 'trades') }}
)
select
    trade_id, account_id, cusip, side, quantity, price,
    round(quantity * price, 2) as notional,
    case when side = 'BUY' then quantity else -quantity end as signed_quantity,
    case when side = 'BUY' then -round(quantity * price, 2)
         else round(quantity * price, 2) end as cash_impact,
    trade_date, settle_date, currency, counterparty, status, version,
    is_late_arriving, business_date
from ranked
where rn = 1
