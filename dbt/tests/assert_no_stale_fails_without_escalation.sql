-- Custom test: fails older than 30 days must not exist unworked.
-- Returns rows (failures) when the invariant is broken.
select trade_id, account_id, age_days
from {{ ref('fct_settlement_fails') }}
where age_days > 30
