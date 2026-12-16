-- Raw tables mirror the S3 raw zone. External stage points at the bucket;
-- the storage integration is created by an admin with the bucket ARN.
-- CREATE STORAGE INTEGRATION custody_s3 TYPE = EXTERNAL_STAGE
--   STORAGE_PROVIDER = 'S3' ENABLED = TRUE
--   STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account>:role/custody-snowflake'
--   STORAGE_ALLOWED_LOCATIONS = ('s3://custody-lakehouse-prod/raw/');
CREATE STAGE IF NOT EXISTS CUSTODY.RAW.CUSTODY_RAW_STAGE
  STORAGE_INTEGRATION = custody_s3
  URL = 's3://custody-lakehouse-prod/raw/'
  FILE_FORMAT = (TYPE = PARQUET);

CREATE TABLE IF NOT EXISTS CUSTODY.RAW.TRADES (
  trade_id STRING, account_id STRING, cusip STRING, side STRING,
  quantity NUMBER(18,4), price NUMBER(18,4), trade_date DATE,
  settle_date DATE, currency STRING, counterparty STRING, status STRING,
  version INTEGER, is_late_arriving BOOLEAN, source_file STRING,
  ingested_at TIMESTAMP_NTZ, business_date DATE
) CLUSTER BY (business_date, account_id);

CREATE TABLE IF NOT EXISTS CUSTODY.RAW.POSITIONS (
  account_id STRING, cusip STRING, quantity NUMBER(18,4), as_of DATE,
  market_price NUMBER(18,4), ingested_at TIMESTAMP_NTZ, business_date DATE
) CLUSTER BY (business_date, account_id);

CREATE TABLE IF NOT EXISTS CUSTODY.RAW.CASH_BALANCES (
  account_id STRING, currency STRING, balance NUMBER(18,2), as_of DATE,
  ingested_at TIMESTAMP_NTZ, business_date DATE
);
CREATE TABLE IF NOT EXISTS CUSTODY.RAW.SECURITIES (
  cusip STRING, isin STRING, ticker STRING, asset_class STRING,
  currency STRING, issuer STRING, ingested_at TIMESTAMP_NTZ, business_date DATE
);
CREATE TABLE IF NOT EXISTS CUSTODY.RAW.CORPORATE_ACTIONS (
  cusip STRING, action_type STRING, ex_date DATE, ratio NUMBER(18,6),
  cash_amount NUMBER(18,4), currency STRING,
  ingested_at TIMESTAMP_NTZ, business_date DATE
);
CREATE TABLE IF NOT EXISTS CUSTODY.RAW.SETTLEMENTS (
  trade_id STRING, settled_at TIMESTAMP_NTZ, business_date DATE
);

-- Idempotent load for one business date: delete the partition, COPY it back.
-- Airflow renders :business_date. Re-running a date is always safe.
-- DELETE FROM CUSTODY.RAW.TRADES WHERE business_date = :business_date;
-- COPY INTO CUSTODY.RAW.TRADES FROM @CUSTODY.RAW.CUSTODY_RAW_STAGE/trades/
--   PATTERN = '.*business_date=:business_date/.*[.]parquet'
--   MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE FORCE = TRUE;
