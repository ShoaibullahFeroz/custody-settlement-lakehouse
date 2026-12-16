# Operations runbook

## Daily checks (in order)
1. Airflow DAG `custody_daily_pipeline` green before 09:00 ET.
2. `fct_settlement_fails` — work 30+ first, then 8-30. Escalate any fail
   with notional > 100k to the settlements desk same day.
3. `fct_cash_forecast` where status = SHORTFALL — fund or hold buys.
4. Position breaks from the reconciliation test — check for late-arriving
   or corrected trades before querying the custodian.

## Restating a date
Re-run the DAG for that logical date (or backfill a range). Every step is
idempotent per business_date; corrected trade files should be re-landed
with a higher `version`.

## Quarantine
Inspect `quarantine/trades/business_date=.../` reject_reason values.
Fix upstream, re-land the file, re-run the date. Never hand-edit raw.

## Incident: source file never lands
Sensor times out after 1h and the DAG fails loudly. Do not force-run
downstream tasks — marts would publish stale positions as current.
