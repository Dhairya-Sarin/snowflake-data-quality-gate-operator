#!/usr/bin/env python3
"""
Verify integration test results after the DAG has run.

USAGE:
    python integration_test/03_verify_results.py \
        --account YOUR_ACCOUNT --user YOUR_USER \
        --password YOUR_PASSWORD --database TEST_DB --warehouse COMPUTE_WH
"""

from __future__ import annotations

import argparse

import snowflake.connector


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify integration test results")
    parser.add_argument("--account", required=True)
    parser.add_argument("--user", required=True)
    parser.add_argument("--password", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", default="PUBLIC")
    parser.add_argument("--warehouse", required=True)
    args = parser.parse_args()

    print("\n" + "=" * 60)
    print("  Integration Test — Results Verification")
    print("=" * 60)

    passed = 0
    failed = 0

    conn = snowflake.connector.connect(
        account=args.account,
        user=args.user,
        password=args.password,
        database=args.database,
        schema=args.schema,
        warehouse=args.warehouse,
    )
    cur = conn.cursor()

    # Check 1: ORDERS has 50 rows
    cur.execute(f"SELECT COUNT(*) FROM {args.database}.{args.schema}.ORDERS")
    count = cur.fetchone()[0]
    if count == 50:
        print(f"\n  ✅ CHECK 1: ORDERS has {count} rows (expected 50)")
        print("     Append worked, merge deduped correctly")
        passed += 1
    else:
        print(f"\n  ❌ CHECK 1: ORDERS has {count} rows (expected 50)")
        failed += 1

    # Check 2: ORDERS_BAD_TEST has 0 rows
    cur.execute(f"SELECT COUNT(*) FROM {args.database}.{args.schema}.ORDERS_BAD_TEST")
    count = cur.fetchone()[0]
    if count == 0:
        print(f"\n  ✅ CHECK 2: ORDERS_BAD_TEST has {count} rows (expected 0)")
        print("     Quality gate blocked bad data from production")
        passed += 1
    else:
        print(f"\n  ❌ CHECK 2: ORDERS_BAD_TEST has {count} rows (expected 0)")
        failed += 1

    # Check 3: No leftover staging tables
    cur.execute(f"""
        SELECT TABLE_NAME FROM {args.database}.INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = '{args.schema}'
          AND TABLE_NAME LIKE '__STG_%'
    """)
    leftover = [r[0] for r in cur.fetchall()]
    if not leftover:
        print("\n  ✅ CHECK 3: No leftover staging tables found")
        print("     Cleanup ran correctly, even after failures")
        passed += 1
    else:
        print(f"\n  ❌ CHECK 3: Found {len(leftover)} leftover staging table(s): {leftover}")
        failed += 1

    cur.close()
    conn.close()

    print(f"\n{'=' * 60}")
    print(f"  RESULTS: {passed} passed, {failed} failed out of {passed + failed}")
    print(f"{'=' * 60}\n")

    return 1 if failed > 0 else 0


if __name__ == "__main__":
    exit(main())
