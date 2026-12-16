select account_id, currency, balance, as_of, business_date
from {{ source('raw', 'cash_balances') }}
qualify row_number() over (partition by account_id, currency, business_date
                           order by ingested_at desc) = 1
