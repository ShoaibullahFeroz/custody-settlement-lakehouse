"""Landing -> raw for positions, cash balances and the securities master.

Positions/cash are full daily snapshots (overwrite the partition).
Securities is a slowly changing reference file: raw keeps every daily
snapshot so dbt can build SCD2 history from it.
"""
from __future__ import annotations
import logging
from common import parse_args, position_schema, spark_session, zone_path
log = logging.getLogger(__name__)
SCHEMAS = {"positions": position_schema}

def main() -> None:
    args = parse_args()
    spark = spark_session(f"custody-ingest-{args.dataset}")
    from pyspark.sql import functions as F
    reader = spark.read.option("header", True)
    if args.dataset in SCHEMAS:
        reader = reader.schema(SCHEMAS[args.dataset]())
    df = (reader.csv(zone_path(args.bucket, "landing", args.dataset, args.business_date))
          .withColumn("ingested_at", F.current_timestamp())
          .withColumn("business_date", F.lit(args.business_date)))
    if df.count() == 0:
        raise SystemExit(f"empty {args.dataset} file for {args.business_date}")
    (df.write.mode("overwrite").partitionBy("business_date")
     .parquet(zone_path(args.bucket, "raw", args.dataset, args.business_date)))
    spark.stop()

if __name__ == "__main__":
    main()
