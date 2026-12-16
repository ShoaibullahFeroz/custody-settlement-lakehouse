"""S3 zone IO with boto3. Imported lazily so unit tests need no AWS SDK."""
from __future__ import annotations
import logging
from .config import Settings
log = logging.getLogger(__name__)

def _client(settings: Settings):
    import boto3  # local import: optional dependency outside AWS
    return boto3.client("s3", region_name=settings.aws_region)

def list_landing_files(settings: Settings, dataset: str, business_date: str) -> list[str]:
    prefix = settings.zone_prefix("landing", dataset, business_date)
    resp = _client(settings).list_objects_v2(Bucket=settings.s3_bucket, Prefix=prefix)
    keys = [o["Key"] for o in resp.get("Contents", []) if not o["Key"].endswith("/")]
    log.info("landing %s %s: %d files", dataset, business_date, len(keys))
    return keys

def move_to_quarantine(settings: Settings, key: str, reason: str) -> str:
    """Bad files are quarantined with the reason in object metadata, never deleted."""
    dest = "quarantine/" + key.split("/", 1)[-1]
    s3 = _client(settings)
    s3.copy_object(Bucket=settings.s3_bucket,
                   CopySource={"Bucket": settings.s3_bucket, "Key": key},
                   Key=dest, Metadata={"quarantine-reason": reason[:1024]},
                   MetadataDirective="REPLACE")
    s3.delete_object(Bucket=settings.s3_bucket, Key=key)
    log.warning("quarantined %s -> %s (%s)", key, dest, reason)
    return dest
