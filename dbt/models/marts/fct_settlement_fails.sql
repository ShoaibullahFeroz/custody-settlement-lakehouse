{{ config(cluster_by=['business_date', 'account_id']) }}
-- Executed, unsettled, past settle_date. One row per failing trade per day.
select
    t.trade_id, t.account_id, t.cusip, s.ticker, t.side, t.quantity,
    t.notional, t.trade_date, t.settle_date,
    datediff(day, t.settle_date, current_date) as age_days,
    {{ aging_bucket("datediff(day, t.settle_date, current_date)") }} as aging_bucket,
    current_date as business_date
from {{ ref('stg_trades') }} t
left join {{ ref('stg_securities') }} s
  on s.cusip = t.cusip and s.business_date = t.business_date
left join {{ source('raw', 'settlements') }} st
  on st.trade_id = t.trade_id
where t.status != 'CANCELLED'
  and st.trade_id is null
  and t.settle_date < current_date
