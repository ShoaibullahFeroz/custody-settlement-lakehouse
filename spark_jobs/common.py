"""Shared Spark session + explicit schemas.

Schemas are declared, never inferred: a custodian file that silently
changes a column type must fail the job, not corrupt the warehouse.
"""
from __future__ import annotations
import argparse, logging, sys
log = logging.getLogger(__name__)

def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--business-date", required=True, help="YYYY-MM-DD")
    p.add_argument("--bucket", required=True)
    p.add_argument("--dataset", required=True)
    return p.parse_args(argv)

def spark_session(app: str):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app)
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .getOrCreate())

def trade_schema():
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("trade_id", T.StringType(), False),
        T.StructField("account_id", T.StringType(), False),
        T.StructField("cusip", T.StringType(), False),
        T.StructField("side", T.StringType(), False),
        T.StructField("quantity", T.DecimalType(18, 4), False),
        T.StructField("price", T.DecimalType(18, 4), False),
        T.StructField("trade_date", T.DateType(), False),
        T.StructField("settle_date", T.DateType(), False),
        T.StructField("currency", T.StringType(), False),
        T.StructField("counterparty", T.StringType(), True),
        T.StructField("status", T.StringType(), False),
        T.StructField("version", T.IntegerType(), False),
    ])

def position_schema():
    from pyspark.sql import types as T
    return T.StructType([
        T.StructField("account_id", T.StringType(), False),
        T.StructField("cusip", T.StringType(), False),
        T.StructField("quantity", T.DecimalType(18, 4), False),
        T.StructField("as_of", T.DateType(), False),
        T.StructField("market_price", T.DecimalType(18, 4), True),
    ])

def zone_path(bucket: str, zone: str, dataset: str, business_date: str) -> str:
    return f"s3://{bucket}/{zone}/{dataset}/business_date={business_date}/"

def fail(message: str) -> None:
    log.error(message); sys.exit(1)
