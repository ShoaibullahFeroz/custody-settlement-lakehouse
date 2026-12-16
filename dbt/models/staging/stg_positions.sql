select account_id, cusip, quantity, as_of, market_price,
       round(quantity * coalesce(market_price, 0), 2) as market_value,
       business_date
from {{ source('raw', 'positions') }}
qualify row_number() over (partition by account_id, cusip, business_date
                           order by ingested_at desc) = 1
