-- Reported position must equal opening + cumulative traded quantity.
-- Opening is the earliest reported snapshot per account/security.
with opening as (
    select account_id, cusip, quantity as opening_qty, business_date
    from {{ ref('stg_positions') }}
    qualify row_number() over (partition by account_id, cusip
                               order by business_date) = 1
),
latest as (
    select account_id, cusip, quantity as reported_qty, business_date
    from {{ ref('stg_positions') }}
    qualify row_number() over (partition by account_id, cusip
                               order by business_date desc) = 1
),
activity as (
    select account_id, cusip, sum(signed_quantity) as traded_qty
    from {{ ref('stg_trades') }}
    where status != 'CANCELLED'
    group by 1, 2
)
select l.account_id, l.cusip, l.reported_qty,
       o.opening_qty + coalesce(a.traded_qty, 0) as expected_qty
from latest l
join opening o on o.account_id = l.account_id and o.cusip = l.cusip
left join activity a on a.account_id = l.account_id and a.cusip = l.cusip
where abs(l.reported_qty - (o.opening_qty + coalesce(a.traded_qty, 0))) > 0.0001
  and l.business_date > o.business_date
