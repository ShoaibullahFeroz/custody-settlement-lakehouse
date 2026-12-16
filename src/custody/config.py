"""Environment-driven configuration. No secrets in code."""
from __future__ import annotations
import os
from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    env: str = "dev"
    s3_bucket: str = "custody-lakehouse-dev"
    aws_region: str = "us-east-1"
    snowflake_account: str = ""
    snowflake_database: str = "CUSTODY"
    snowflake_warehouse: str = "CUSTODY_WH"
    snowflake_role: str = "CUSTODY_LOADER"
    settlement_lag_days: int = 1  # T+1 for US equities

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            env=os.getenv("CUSTODY_ENV", "dev"),
            s3_bucket=os.environ["CUSTODY_S3_BUCKET"] if "CUSTODY_S3_BUCKET" in os.environ else "custody-lakehouse-dev",
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
            snowflake_account=os.getenv("SNOWFLAKE_ACCOUNT", ""),
            snowflake_database=os.getenv("SNOWFLAKE_DATABASE", "CUSTODY"),
            snowflake_warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "CUSTODY_WH"),
            snowflake_role=os.getenv("SNOWFLAKE_ROLE", "CUSTODY_LOADER"),
            settlement_lag_days=int(os.getenv("SETTLEMENT_LAG_DAYS", "1")),
        )

    def zone_prefix(self, zone: str, dataset: str, business_date: str) -> str:
        if zone not in {"landing", "raw", "curated", "quarantine"}:
            raise ValueError(f"unknown zone {zone!r}")
        y, m, d = business_date.split("-")
        return f"{zone}/{dataset}/business_date={business_date}/year={y}/month={m}/day={d}/"
