"""
Cree les buckets du Data Lake dans MinIO (idempotent : relancable sans risque).

    dcb exec spark-batch python scripts/minio/create_buckets.py
"""
from __future__ import annotations

import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from src.common import config


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def main() -> int:
    s3 = s3_client()
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    for bucket in config.BUCKETS:
        if bucket in existing:
            print(f"[OK  ] {bucket} existe deja")
            continue
        try:
            s3.create_bucket(Bucket=bucket)
            print(f"[NEW ] {bucket} cree")
        except ClientError as exc:
            print(f"[FAIL] {bucket} : {exc}", file=sys.stderr)
            return 1
    print("Buckets presents :", sorted(b["Name"] for b in s3.list_buckets()["Buckets"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
