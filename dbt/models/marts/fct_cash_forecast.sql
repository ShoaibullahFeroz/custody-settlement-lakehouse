-- Opening cash + trade cash settling in the next 7 days, shortfall flag.
with flows as (
    select account_id, currency, sum(cash_impact) as settling_cash
    from {{ ref('stg_trades') }}
    where status != 'CANCELLED'
      and settle_date between current_date and dateadd(day, 7, current_date)
    group by 1, 2
)
select
    c.account_id, c.currency, c.balance as opening_cash,
    coalesce(f.settling_cash, 0) as settling_cash_7d,
    c.balance + coalesce(f.settling_cash, 0) as projected_cash,
    case when c.balance + coalesce(f.settling_cash, 0) < 0
         then 'SHORTFALL' else 'OK' end as status,
    c.business_date
from {{ ref('stg_cash_balances') }} c
left join flows f
  on f.account_id = c.account_id and f.currency = c.currency
where c.business_date = (select max(business_date) from {{ ref('stg_cash_balances') }})
