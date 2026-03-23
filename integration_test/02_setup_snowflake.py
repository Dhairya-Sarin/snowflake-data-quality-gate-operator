#!/usr/bin/env python3
"""
Create the Snowflake target table and (optionally) storage integration.

USAGE:
    pip install snowflake-connector-python
    python integration_test/02_setup_snowflake.py \
        --account   YOUR_ACCOUNT     \
        --user      YOUR_USER        \
        --password  YOUR_PASSWORD     \
        --database  TEST_DB           \
        --schema    PUBLIC            \
        --warehouse YOUR_WH

This creates:
    TEST_DB.PUBLIC.ORDERS              (target table)
    TEST_DB.PUBLIC.ORDERS_BAD_TEST     (second target for bad-data test)

NOTE: If you use a storage integration for S3 access, create it manually:
    CREATE OR REPLACE STORAGE INTEGRATION s3_integration
      TYPE = EXTERNAL_STAGE
      STORAGE_PROVIDER = 'S3'
      ENABLED = TRUE
      STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::YOUR_ACCOUNT:role/YOUR_ROLE'
      STORAGE_ALLOWED_LOCATIONS = ('s3://YOUR_BUCKET/');
"""

from __future__ import annotations

import argparse

import snowflake.connector

TABLE_DDL = """
CREATE TABLE IF NOT EXISTS {database}.{schema}.{table} (
    ORDER_ID       VARCHAR(20),
    CUSTOMER_ID    VARCHAR(20),
    ORDER_TS       TIMESTAMP_TZ,
    STATUS         VARCHAR(20),
    TOTAL_AMOUNT   NUMBER(10, 2)
)
"""


def main():
    parser = argparse.ArgumentParser(description="Set up Snowflake tables for integration test")
    parser.add_argument("--account",   required=True)
    parser.add_argument("--user",      required=True)
    parser.add_argument("--password",  required=True)
    parser.add_argument("--database",  required=True)
    parser.add_argument("--schema",    default="PUBLIC")
    parser.add_argument("--warehouse", required=True)
    args = parser.parse_args()

    conn = snowflake.connector.connect(
        account=args.account,
        user=args.user,
        password=args.password,
        database=args.database,
        schema=args.schema,
        warehouse=args.warehouse,
    )
    cur = conn.cursor()

    print("\n❄️  Setting up Snowflake tables...\n")

    for table_name in ["ORDERS", "ORDERS_BAD_TEST"]:
        ddl = TABLE_DDL.format(
            database=args.database,
            schema=args.schema,
            table=table_name,
        )
        cur.execute(ddl)
        print(f"  ✅ Created {args.database}.{args.schema}.{table_name}")

    # Truncate to ensure clean state
    for table_name in ["ORDERS", "ORDERS_BAD_TEST"]:
        cur.execute(f"TRUNCATE TABLE IF EXISTS {args.database}.{args.schema}.{table_name}")
        print(f"  🧹 Truncated {table_name}")

    cur.close()
    conn.close()
    print("\n✅ Snowflake setup complete!\n")


if __name__ == "__main__":
    main()
