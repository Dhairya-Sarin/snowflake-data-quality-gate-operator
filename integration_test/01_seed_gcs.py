#!/usr/bin/env python3
"""
Generate test parquet files and upload them to GCS.

USAGE:
    pip install google-cloud-storage pyarrow
    python integration_test/01_seed_gcs.py --bucket YOUR_GCS_BUCKET

Creates two GCS prefixes:
    gs://BUCKET/test-quality-operator/good_data/orders.parquet
    gs://BUCKET/test-quality-operator/bad_data/orders.parquet

PREREQUISITES:
    - gcloud CLI authenticated: gcloud auth application-default login
    - OR set GOOGLE_APPLICATION_CREDENTIALS env var to a service account key
"""

from __future__ import annotations

import argparse
import io
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import storage


def generate_good_data(num_rows: int = 50) -> pa.Table:
    now = datetime.now(tz=timezone.utc)
    return pa.table({
        "ORDER_ID": [f"ORD-{i:04d}" for i in range(num_rows)],
        "CUSTOMER_ID": [f"CUST-{chr(65 + i % 26)}" for i in range(num_rows)],
        "ORDER_TS": [now - timedelta(hours=i % 20) for i in range(num_rows)],
        "STATUS": [
            ["pending", "shipped", "delivered", "cancelled"][i % 4]
            for i in range(num_rows)
        ],
        "TOTAL_AMOUNT": [round(10.0 + i * 3.33, 2) for i in range(num_rows)],
    })


def generate_bad_data() -> pa.Table:
    old = datetime.now(tz=timezone.utc) - timedelta(hours=72)
    return pa.table({
        "ORDER_ID": pa.array(["ORD-001", "ORD-001", "ORD-003", None, "ORD-005"]),
        "CUSTOMER_ID": pa.array([None, "CUST-B", None, "CUST-C", "CUST-D"]),
        "ORDER_TS": pa.array([old, old, old, old, old]),
        "STATUS": pa.array(["shipped", "INVALID", "unknown", "pending", "cancelled"]),
        "TOTAL_AMOUNT": pa.array([99.99, -10.0, 50.0, 25.0, 0.0]),
    })


def upload_table(bucket_obj, key: str, table: pa.Table) -> None:
    buf = io.BytesIO()
    pq.write_table(table, buf)
    blob = bucket_obj.blob(key)
    blob.upload_from_string(buf.getvalue(), content_type="application/octet-stream")
    print(f"  ✅ Uploaded gs://{bucket_obj.name}/{key}  ({table.num_rows} rows)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed GCS with test parquet files")
    parser.add_argument("--bucket", required=True, help="GCS bucket name")
    parser.add_argument("--prefix", default="test-quality-operator")
    args = parser.parse_args()

    client = storage.Client()
    bucket_obj = client.bucket(args.bucket)

    print("\n📦 Generating and uploading test data to GCS...\n")

    upload_table(bucket_obj, f"{args.prefix}/good_data/orders.parquet", generate_good_data(50))
    upload_table(bucket_obj, f"{args.prefix}/bad_data/orders.parquet", generate_bad_data())

    print(f"\n✅ Done! Data is in gs://{args.bucket}/{args.prefix}/\n")


if __name__ == "__main__":
    main()
