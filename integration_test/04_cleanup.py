#!/usr/bin/env python3
"""
Clean up all test resources after integration testing.

USAGE:
    python integration_test/04_cleanup.py \
        --account YOUR_ACCOUNT --user YOUR_USER \
        --password YOUR_PASSWORD --database TEST_DB --warehouse COMPUTE_WH \
        [--s3-bucket BUCKET --aws-profile PROFILE] \
        [--gcs-bucket BUCKET]
"""

from __future__ import annotations

import argparse

import snowflake.connector


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean up integration test resources")
    parser.add_argument("--account", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", default="PUBLIC")
    parser.add_argument("--warehouse", required=True)
    parser.add_argument("--prefix", default="test-quality-operator")
    parser.add_argument("--s3-bucket", default=None, help="S3 bucket to clean")
    parser.add_argument("--aws-profile", default=None)
    parser.add_argument("--gcs-bucket", default=None, help="GCS bucket to clean")
    args = parser.parse_args()

    print("\n🧹 Cleaning up integration test resources...\n")

    # ── Snowflake ─────────────────────────────────────────────
    conn = snowflake.connector.connect(
        account=args.account,
        user=args.user,
        password=args.password,
        database=args.database,
        schema=args.schema,
        warehouse=args.warehouse,
    )
    cur = conn.cursor()

    for table in ["ORDERS", "ORDERS_BAD_TEST"]:
        cur.execute(f"DROP TABLE IF EXISTS {args.database}.{args.schema}.{table}")
        print(f"  ❄️  Dropped {args.database}.{args.schema}.{table}")

    cur.execute(f"""
        SELECT TABLE_NAME FROM {args.database}.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = '{args.schema}' AND TABLE_NAME LIKE '__STG_%'
    """)
    for row in cur.fetchall():
        cur.execute(f"DROP TABLE IF EXISTS {args.database}.{args.schema}.{row[0]}")
        print(f"  ❄️  Dropped leftover staging table {row[0]}")

    cur.close()
    conn.close()

    # ── S3 ────────────────────────────────────────────────────
    if args.s3_bucket:
        import boto3

        session = boto3.Session(profile_name=args.aws_profile)
        s3 = session.resource("s3")
        bucket = s3.Bucket(args.s3_bucket)
        deleted = 0
        for obj in bucket.objects.filter(Prefix=f"{args.prefix}/"):
            obj.delete()
            deleted += 1
        print(f"  🗑️  Deleted {deleted} S3 objects from s3://{args.s3_bucket}/{args.prefix}/")

    # ── GCS ───────────────────────────────────────────────────
    if args.gcs_bucket:
        from google.cloud import storage

        client = storage.Client()
        bucket = client.bucket(args.gcs_bucket)
        blobs = list(bucket.list_blobs(prefix=f"{args.prefix}/"))
        for blob in blobs:
            blob.delete()
        print(f"  🗑️  Deleted {len(blobs)} GCS objects from gs://{args.gcs_bucket}/{args.prefix}/")

    print("\n✅ Cleanup complete!\n")


if __name__ == "__main__":
    main()
