{{ config(cluster_by=['business_date', 'account_id']) }}
select
    p.account_id, p.cusip, s.ticker, s.asset_class, p.quantity,
    p.market_price, p.market_value, p.business_date,
    round(100 * p.market_value
          / nullif(sum(p.market_value) over (partition by p.account_id,
                                             p.business_date), 0), 2)
        as pct_of_account,
    case when pct_of_account >= 25 then 'CONCENTRATED'
         when pct_of_account >= 10 then 'WATCH' else 'OK' end
        as concentration_flag
from {{ ref('stg_positions') }} p
left join {{ ref('stg_securities') }} s
  on s.cusip = p.cusip and s.business_date = p.business_date
