-- Cumulative traded quantity per account/security up to each business date.
select
    account_id, cusip, trade_date as business_date,
    sum(signed_quantity) over (
        partition by account_id, cusip order by trade_date
        rows between unbounded preceding and current row) as cumulative_qty
from {{ ref('stg_trades') }}
where status != 'CANCELLED'
