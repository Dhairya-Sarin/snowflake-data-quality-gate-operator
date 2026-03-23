#!/usr/bin/env python3
"""
Generate test parquet files and upload them to S3.

USAGE:
    pip install boto3 pyarrow
    python integration_test/01_seed_s3.py \
        --bucket  YOUR_BUCKET \
        --profile YOUR_AWS_PROFILE   # optional, uses default if omitted

Creates two S3 prefixes:
    s3://BUCKET/test-quality-operator/good_data/   (50 clean rows)
    s3://BUCKET/test-quality-operator/bad_data/    (5 rows with problems)
"""

from __future__ import annotations

import argparse
import io
from datetime import datetime, timedelta, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq


def generate_good_data(num_rows: int = 50) -> pa.Table:
    now = datetime.now(tz=timezone.utc)
    return pa.table({
        "ORDER_ID":      [f"ORD-{i:04d}" for i in range(num_rows)],
        "CUSTOMER_ID":   [f"CUST-{chr(65 + i % 26)}" for i in range(num_rows)],
        "ORDER_TS":      [now - timedelta(hours=i % 20) for i in range(num_rows)],
        "STATUS":        [
            ["pending", "shipped", "delivered", "cancelled"][i % 4]
            for i in range(num_rows)
        ],
        "TOTAL_AMOUNT":  [round(10.0 + i * 3.33, 2) for i in range(num_rows)],
    })


def generate_bad_data() -> pa.Table:
    old = datetime.now(tz=timezone.utc) - timedelta(hours=72)
    return pa.table({
        "ORDER_ID":     pa.array(["ORD-001", "ORD-001", "ORD-003", None, "ORD-005"]),
        "CUSTOMER_ID":  pa.array([None, "CUST-B", None, "CUST-C", "CUST-D"]),
        "ORDER_TS":     pa.array([old, old, old, old, old]),
        "STATUS":       pa.array(["shipped", "INVALID", "unknown", "pending", "cancelled"]),
        "TOTAL_AMOUNT": pa.array([99.99, -10.0, 50.0, 25.0, 0.0]),
    })


def upload_table(s3_client, bucket: str, key: str, table: pa.Table) -> None:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)
    s3_client.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    print(f"  ✅ Uploaded s3://{bucket}/{key}  ({table.num_rows} rows)")


def main():
    parser = argparse.ArgumentParser(description="Seed S3 with test parquet files")
    parser.add_argument("--bucket", required=True, help="S3 bucket name")
    parser.add_argument("--profile", default=None, help="AWS CLI profile name")
    parser.add_argument("--prefix", default="test-quality-operator", help="S3 prefix")
    args = parser.parse_args()

    session = boto3.Session(profile_name=args.profile)
    s3 = session.client("s3")

    print("\n📦 Generating and uploading test data...\n")

    good = generate_good_data(50)
    upload_table(s3, args.bucket, f"{args.prefix}/good_data/orders.parquet", good)

    bad = generate_bad_data()
    upload_table(s3, args.bucket, f"{args.prefix}/bad_data/orders.parquet", bad)

    print(f"\n✅ Done! Data is in s3://{args.bucket}/{args.prefix}/\n")


if __name__ == "__main__":
    main()
