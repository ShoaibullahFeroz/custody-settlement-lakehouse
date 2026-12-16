select cusip, isin, ticker, asset_class, currency, issuer, business_date
from {{ source('raw', 'securities') }}
qualify row_number() over (partition by cusip, business_date
                           order by ingested_at desc) = 1
