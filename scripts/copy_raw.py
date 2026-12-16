"""Delete + COPY one business_date of raw parquet into Snowflake.

Credentials come from the environment / secret manager at runtime.
"""
from __future__ import annotations
import argparse, logging, os
log = logging.getLogger(__name__)
TABLES = ["trades", "positions", "cash_balances", "securities",
          "corporate_actions", "settlements"]

def main() -> None:
    ap = argparse.ArgumentParser(); ap.add_argument("--business-date", required=True)
    bd = ap.parse_args().business_date
    import snowflake.connector  # optional dep, present on the Airflow worker
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"], role="CUSTODY_LOADER",
        warehouse="CUSTODY_WH", database="CUSTODY", schema="RAW")
    with conn.cursor() as cur:
        for table in TABLES:
            cur.execute(f"DELETE FROM {table.upper()} WHERE business_date = %s", (bd,))
            cur.execute(
                f"COPY INTO {table.upper()} FROM @CUSTODY_RAW_STAGE/{table}/ "
                f"PATTERN = '.*business_date={bd}/.*[.]parquet' "
                "MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE FORCE = TRUE")
            log.info("loaded %s %s", table, bd)
    conn.close()

if __name__ == "__main__":
    main()
