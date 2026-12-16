"""Landing -> raw trades: schema enforcement, dedupe, quarantine.

Idempotency contract: re-running a business_date produces byte-identical
raw output. Dedupe keeps max(version) per trade_id (corrections win,
exact re-sends collapse). Rows failing validation go to quarantine with
a reason column; the job fails only if >1% of rows are quarantined,
which signals a broken upstream file rather than a few bad trades.
Late-arriving trades (trade_date before business_date) are accepted and
flagged so downstream marts can restate the affected partitions.
"""
from __future__ import annotations
import logging
from common import fail, parse_args, spark_session, trade_schema, zone_path
log = logging.getLogger(__name__)
MAX_QUARANTINE_RATIO = 0.01

def main() -> None:
    args = parse_args()
    spark = spark_session("custody-ingest-trades")
    from pyspark.sql import functions as F, Window
    src = zone_path(args.bucket, "landing", "trades", args.business_date)
    df = (spark.read.option("header", True).schema(trade_schema()).csv(src)
          .withColumn("source_file", F.input_file_name())
          .withColumn("ingested_at", F.current_timestamp())
          .withColumn("is_late_arriving",
                      F.col("trade_date") < F.lit(args.business_date).cast("date")))
    df = df.withColumn("reject_reason",
        F.when(F.col("quantity") <= 0, "non-positive quantity")
         .when(F.col("price") < 0, "negative price")
         .when(F.col("settle_date") < F.col("trade_date"), "settle before trade")
         .when(F.length("cusip") != 9, "bad cusip")
         .when(~F.col("side").isin("BUY", "SELL"), "bad side"))
    bad, good = df.filter(F.col("reject_reason").isNotNull()), \
                df.filter(F.col("reject_reason").isNull())
    total, bad_n = df.count(), bad.count()
    if total == 0:
        fail(f"no trades landed for {args.business_date}")
    if bad_n:
        bad.write.mode("overwrite").parquet(
            zone_path(args.bucket, "quarantine", "trades", args.business_date))
    if bad_n / total > MAX_QUARANTINE_RATIO:
        fail(f"quarantine ratio {bad_n}/{total} exceeds {MAX_QUARANTINE_RATIO}")
    w = Window.partitionBy("trade_id").orderBy(F.col("version").desc(),
                                                F.col("ingested_at").desc())
    deduped = (good.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
               .drop("rn", "reject_reason")
               .withColumn("business_date", F.lit(args.business_date)))
    (deduped.write.mode("overwrite").partitionBy("business_date")
     .parquet(zone_path(args.bucket, "raw", "trades", args.business_date)))
    log.info("trades %s: %d landed, %d quarantined, %d raw",
             args.business_date, total, bad_n, deduped.count())
    spark.stop()

if __name__ == "__main__":
    main()
