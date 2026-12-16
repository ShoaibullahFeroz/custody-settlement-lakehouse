"""Raw -> curated: corporate-action adjustment + settlement-fail detection.

Reads raw trades/positions/corporate actions for the business date,
applies splits to position quantity, and writes:
  curated/adjusted_positions  - post-action positions
  curated/settlement_fails    - unsettled trades past settle_date, aged
Settlement confirmations land as raw/settlements (trade_id, settled_at);
a trade with no confirmation and settle_date < business_date is a fail.
"""
from __future__ import annotations
import logging
from common import parse_args, spark_session, zone_path
log = logging.getLogger(__name__)

def main() -> None:
    args = parse_args()
    spark = spark_session("custody-curated-settlement")
    from pyspark.sql import functions as F
    bd = args.business_date
    trades = spark.read.parquet(zone_path(args.bucket, "raw", "trades", bd))
    positions = spark.read.parquet(zone_path(args.bucket, "raw", "positions", bd))
    actions = spark.read.parquet(zone_path(args.bucket, "raw", "corporate_actions", bd))
    settled = spark.read.parquet(zone_path(args.bucket, "raw", "settlements", bd))

    splits = (actions.filter((F.col("action_type") == "SPLIT")
                             & (F.col("ex_date") <= F.lit(bd).cast("date")))
              .groupBy("cusip").agg(F.expr("product(ratio)").alias("split_factor")))
    adjusted = (positions.join(splits, "cusip", "left")
                .withColumn("quantity",
                            F.col("quantity") * F.coalesce("split_factor", F.lit(1)))
                .withColumn("business_date", F.lit(bd)).drop("split_factor"))
    (adjusted.write.mode("overwrite").partitionBy("business_date")
     .parquet(zone_path(args.bucket, "curated", "adjusted_positions", bd)))

    fails = (trades.filter(F.col("status") != "CANCELLED")
             .join(settled.select("trade_id"), "trade_id", "left_anti")
             .filter(F.col("settle_date") < F.lit(bd).cast("date"))
             .withColumn("age_days", F.datediff(F.lit(bd).cast("date"), "settle_date"))
             .withColumn("aging_bucket",
                 F.when(F.col("age_days") <= 3, "1-3")
                  .when(F.col("age_days") <= 7, "4-7")
                  .when(F.col("age_days") <= 30, "8-30").otherwise("30+"))
             .withColumn("notional", F.round(F.col("quantity") * F.col("price"), 2))
             .withColumn("business_date", F.lit(bd)))
    (fails.write.mode("overwrite").partitionBy("business_date")
     .parquet(zone_path(args.bucket, "curated", "settlement_fails", bd)))
    log.info("curated %s: %d fails", bd, fails.count())
    spark.stop()

if __name__ == "__main__":
    main()
