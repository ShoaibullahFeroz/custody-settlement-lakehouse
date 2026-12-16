"""Daily custody pipeline: land -> Spark raw -> Snowflake COPY -> dbt -> gates.

Schedule: weekdays 06:00 America/New_York, after custodian files land.
Backfill: `airflow dags backfill custody_daily_pipeline -s 2026-12-01 -e
2026-12-15` - every step is idempotent per business_date (partition
overwrite in S3, delete+COPY in Snowflake, dbt full-refresh of marts),
so re-running a date restates it cleanly, including late-arriving trades.
"""
from __future__ import annotations
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.trigger_rule import TriggerRule

BUCKET = os.environ.get("CUSTODY_S3_BUCKET", "custody-lakehouse-prod")
BD = "{{ ds }}"  # business date = logical date

default_args = {
    "owner": "custody-data",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "email_on_failure": True,
    "email": [os.environ.get("CUSTODY_ALERT_EMAIL", "custody-ops@example.com")],
    "sla": timedelta(hours=3),
}

with DAG(
    dag_id="custody_daily_pipeline",
    description="Trades/positions/cash/securities custody settlement pipeline",
    schedule="0 6 * * 1-5",
    start_date=datetime(2026, 1, 5),
    catchup=False,
    max_active_runs=1,  # partitions must not be restated concurrently
    default_args=default_args,
    tags=["custody", "settlement"],
) as dag:
    sensors = [
        S3KeySensor(task_id=f"sense_{ds}_landing",
                    bucket_name=BUCKET,
                    bucket_key=f"landing/{ds}/business_date={BD}/*",
                    wildcard_match=True, poke_interval=300, timeout=3600,
                    mode="reschedule")
        for ds in ("trades", "positions", "cash_balances", "securities")
    ]

    def spark(task_id, script, dataset=None):
        extra = f" --dataset {dataset}" if dataset else ""
        return BashOperator(
            task_id=task_id,
            bash_command=(f"spark-submit /opt/custody/spark_jobs/{script} "
                          f"--business-date {BD} --bucket {BUCKET}{extra}"))

    ingest_trades = spark("ingest_trades", "ingest_trades.py", "trades")
    ingest_rest = [spark(f"ingest_{ds}", "ingest_positions_cash_securities.py", ds)
                   for ds in ("positions", "cash_balances", "securities",
                              "corporate_actions", "settlements")]
    curated = spark("curated_settlement", "curated_settlement.py", "trades")

    copy_to_snowflake = BashOperator(
        task_id="copy_raw_to_snowflake",
        bash_command=f"python /opt/custody/scripts/copy_raw.py --business-date {BD}")

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command="cd /opt/custody/dbt && dbt build --target prod "
                     "--select staging intermediate marts snapshots")

    quality_gate = BashOperator(
        task_id="reconciliation_gate",
        bash_command="cd /opt/custody/dbt && dbt test --target prod "
                     "--select test_type:singular",
        trigger_rule=TriggerRule.ALL_SUCCESS)

    publish = BashOperator(
        task_id="publish_run_manifest",
        bash_command=f"python /opt/custody/scripts/publish_manifest.py "
                     f"--business-date {BD} --bucket {BUCKET}")

    sensors >> ingest_trades >> ingest_rest >> curated >> copy_to_snowflake \
        >> dbt_build >> quality_gate >> publish
