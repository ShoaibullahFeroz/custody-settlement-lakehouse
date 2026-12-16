"""Write a run manifest to S3 so consumers know a business_date is complete."""
from __future__ import annotations
import argparse, json
from datetime import datetime, timezone

def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--business-date", required=True); ap.add_argument("--bucket", required=True)
    a = ap.parse_args()
    import boto3
    body = json.dumps({"business_date": a.business_date, "status": "complete",
                       "published_at": datetime.now(timezone.utc).isoformat()})
    boto3.client("s3").put_object(
        Bucket=a.bucket, Key=f"manifests/business_date={a.business_date}.json",
        Body=body.encode(), ContentType="application/json")

if __name__ == "__main__":
    main()
