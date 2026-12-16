select
    coalesce(p.account_id, c.account_id) as account_id,
    coalesce(p.securities_value, 0) as securities_value,
    coalesce(c.cash_value, 0) as cash_value,
    coalesce(p.securities_value, 0) + coalesce(c.cash_value, 0) as nav,
    coalesce(p.business_date, c.business_date) as business_date
from (select account_id, business_date, sum(market_value) as securities_value
      from {{ ref('fct_positions') }} group by 1, 2) p
full outer join (select account_id, business_date, sum(balance) as cash_value
                 from {{ ref('stg_cash_balances') }} group by 1, 2) c
  on c.account_id = p.account_id and c.business_date = p.business_date
