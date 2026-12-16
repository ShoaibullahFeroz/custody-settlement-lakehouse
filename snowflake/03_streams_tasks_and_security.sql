-- Change capture + scheduled merge for late-arriving / corrected trades.
CREATE STREAM IF NOT EXISTS CUSTODY.RAW.TRADES_STREAM
  ON TABLE CUSTODY.RAW.TRADES APPEND_ONLY = FALSE;

CREATE TABLE IF NOT EXISTS CUSTODY.STAGING.TRADES_CURRENT (
  trade_id STRING PRIMARY KEY, account_id STRING, cusip STRING, side STRING,
  quantity NUMBER(18,4), price NUMBER(18,4), trade_date DATE,
  settle_date DATE, currency STRING, status STRING, version INTEGER,
  updated_at TIMESTAMP_NTZ
) CLUSTER BY (account_id, trade_date);

CREATE TASK IF NOT EXISTS CUSTODY.STAGING.MERGE_TRADES_TASK
  WAREHOUSE = CUSTODY_WH SCHEDULE = 'USING CRON 30 6 * * 1-5 America/New_York'
  WHEN SYSTEM$STREAM_HAS_DATA('CUSTODY.RAW.TRADES_STREAM')
AS
MERGE INTO CUSTODY.STAGING.TRADES_CURRENT AS tgt
USING (
  SELECT * FROM CUSTODY.RAW.TRADES_STREAM
  QUALIFY ROW_NUMBER() OVER (PARTITION BY trade_id
                             ORDER BY version DESC, ingested_at DESC) = 1
) AS src
ON tgt.trade_id = src.trade_id
WHEN MATCHED AND src.version > tgt.version THEN UPDATE SET
  quantity = src.quantity, price = src.price, status = src.status,
  version = src.version, updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT
  (trade_id, account_id, cusip, side, quantity, price, trade_date,
   settle_date, currency, status, version, updated_at)
  VALUES (src.trade_id, src.account_id, src.cusip, src.side, src.quantity,
          src.price, src.trade_date, src.settle_date, src.currency,
          src.status, src.version, CURRENT_TIMESTAMP());
-- ALTER TASK CUSTODY.STAGING.MERGE_TRADES_TASK RESUME;

-- Account identifiers are sensitive: mask for readers, row-access by desk.
CREATE MASKING POLICY IF NOT EXISTS CUSTODY.MARTS.MASK_ACCOUNT AS (val STRING)
  RETURNS STRING ->
  CASE WHEN CURRENT_ROLE() IN ('CUSTODY_LOADER', 'SYSADMIN') THEN val
       ELSE 'ACC-***' || RIGHT(val, 3) END;
-- ALTER TABLE CUSTODY.MARTS.FCT_POSITIONS
--   MODIFY COLUMN account_id SET MASKING POLICY CUSTODY.MARTS.MASK_ACCOUNT;
