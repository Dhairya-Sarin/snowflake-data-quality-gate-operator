#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════
  END-TO-END LOCAL TEST — SnowflakeDataQualityGateOperator
═══════════════════════════════════════════════════════════════════════

This script simulates the FULL operator pipeline on your laptop using:
  • DuckDB    → stands in for Snowflake (supports COPY, MERGE, SQL)
  • Local dir → stands in for S3 (parquet files on disk)

It runs 5 test scenarios that exercise every code path:
  1. Good data   + all checks pass   → data promoted (append)
  2. Good data   + merge strategy    → data merged on key
  3. Bad data    + null check fails  → RuntimeError raised
  4. Bad data    + on_failure='warn' → returns failure report
  5. Empty files + row count fails   → RuntimeError raised

No cloud accounts, no Docker, no network — just: pip install + python.

USAGE:
    pip install -e ".[dev]"
    pip install duckdb pyarrow
    python tests/test_local_e2e.py
═══════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

# ─── Add project root to path ────────────────────────────────────────
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from airflow_s3_snowflake_quality.checks import (
    AcceptedValuesCheck,
    CheckResult,
    CustomSQLCheck,
    FreshnessCheck,
    NullCheck,
    RowCountCheck,
    UniquenessCheck,
)

# ═════════════════════════════════════════════════════════════════════
# DuckDB cursor wrapper — makes DuckDB behave like Snowflake's cursor
# ═════════════════════════════════════════════════════════════════════

class DuckDBSnowflakeCursor:
    """Wraps a DuckDB connection to act like a Snowflake DB-API cursor."""

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self._last_results: list = []
        self.rowcount: int = 0

    def execute(self, sql: str) -> None:
        # Translate Snowflake-isms to DuckDB equivalents
        normalized = sql.strip()

        # DESCRIBE TABLE → DuckDB DESCRIBE
        if normalized.upper().startswith("DESCRIBE TABLE"):
            table = normalized.split()[-1]
            result = self._conn.execute(f"DESCRIBE {table}").fetchall()
            self._last_results = [(row[0],) for row in result]
            self.rowcount = len(self._last_results)
            return

        # TRANSIENT keyword not supported in DuckDB — strip it
        if "TRANSIENT TABLE" in normalized.upper():
            normalized = normalized.replace("TRANSIENT TABLE", "TABLE")
            normalized = normalized.replace("transient table", "table")
            normalized = normalized.replace("TRANSIENT table", "table")

        # CREATE ... LIKE → DuckDB supports this natively
        # TRUNCATE TABLE IF EXISTS → DuckDB uses DELETE FROM
        if normalized.upper().startswith("TRUNCATE TABLE IF EXISTS"):
            table = normalized.split()[-1]
            normalized = f"DELETE FROM {table}"

        result = self._conn.execute(normalized)
        try:
            self._last_results = result.fetchall()
        except Exception:
            self._last_results = []
        self.rowcount = len(self._last_results)

    def fetchone(self):
        return self._last_results[0] if self._last_results else None

    def fetchall(self):
        return self._last_results

    def close(self):
        pass  # DuckDB connection managed externally


# ═════════════════════════════════════════════════════════════════════
# Test data generators
# ═════════════════════════════════════════════════════════════════════

def generate_good_parquet(path: str, num_rows: int = 50) -> None:
    """Create a parquet file with clean, valid data."""
    now = datetime.now(tz=timezone.utc)
    table = pa.table({
        "order_id":     [f"ORD-{i:04d}" for i in range(num_rows)],
        "customer_id":  [f"CUST-{chr(65 + i % 26)}" for i in range(num_rows)],
        "order_ts":     [now - timedelta(hours=i % 20) for i in range(num_rows)],
        "status":       [
            ["pending", "shipped", "delivered", "cancelled"][i % 4]
            for i in range(num_rows)
        ],
        "total_amount": [round(10.0 + i * 3.33, 2) for i in range(num_rows)],
    })
    pq.write_table(table, path)


def generate_bad_parquet(path: str) -> None:
    """Create a parquet file with data quality problems."""
    old = datetime.now(tz=timezone.utc) - timedelta(hours=72)
    table = pa.table({
        "order_id":     ["ORD-001", "ORD-001", "ORD-003", None, "ORD-005"],
        "customer_id":  [None,       "CUST-B",  None,      "CUST-C", "CUST-D"],
        "order_ts":     [old, old, old, old, old],
        "status":       ["shipped", "INVALID", "unknown", "pending", "cancelled"],
        "total_amount": [99.99, -10.0, 50.0, 25.0, 0.0],
    })
    pq.write_table(table, path)


def generate_empty_parquet(path: str) -> None:
    """Create a parquet file with schema but zero rows."""
    table = pa.table({
        "order_id":     pa.array([], type=pa.string()),
        "customer_id":  pa.array([], type=pa.string()),
        "order_ts":     pa.array([], type=pa.timestamp("us", tz="UTC")),
        "status":       pa.array([], type=pa.string()),
        "total_amount": pa.array([], type=pa.float64()),
    })
    pq.write_table(table, path)


# ═════════════════════════════════════════════════════════════════════
# Pipeline simulator — replicates what the operator does
# ═════════════════════════════════════════════════════════════════════

def run_pipeline(
    cursor: DuckDBSnowflakeCursor,
    parquet_path: str,
    target_table: str,
    staging_table: str,
    checks: list,
    load_strategy: str = "append",
    merge_keys: list[str] | None = None,
    on_failure: str = "fail",
) -> dict:
    """Simulate the operator's execute() method using DuckDB."""

    # ── 1. Create target table if needed ──────────────────────────
    cursor.execute(
        f"CREATE TABLE IF NOT EXISTS {target_table} "
        f"AS SELECT * FROM '{parquet_path}' LIMIT 0"
    )

    # ── 2. Create staging table ───────────────────────────────────
    cursor.execute(f"DROP TABLE IF EXISTS {staging_table}")
    cursor.execute(f"CREATE TABLE {staging_table} AS SELECT * FROM '{parquet_path}' LIMIT 0")

    # ── 3. Load data into staging (equivalent to COPY INTO) ──────
    cursor.execute(f"INSERT INTO {staging_table} SELECT * FROM '{parquet_path}'")
    cursor.execute(f"SELECT COUNT(*) FROM {staging_table}")
    rows_loaded = cursor.fetchone()[0]
    print(f"    Staged {rows_loaded} rows")

    # ── 4. Run quality checks ─────────────────────────────────────
    results: list[CheckResult] = []
    for check in checks:
        result = check.validate(cursor, staging_table)
        status_icon = "✅" if result.passed else "❌"
        print(f"    {status_icon} {result.check_name}: {result.message}")
        results.append(result)

    failed = [r for r in results if not r.passed]

    # ── 5. Handle failure ─────────────────────────────────────────
    if failed:
        if on_failure == "warn":
            print(f"    ⚠️  {len(failed)} check(s) failed — warn mode, continuing")
            return {"status": "quality_check_failed", "failed": len(failed)}
        else:
            cursor.execute(f"DROP TABLE IF EXISTS {staging_table}")
            raise RuntimeError(
                f"Quality gate FAILED: {len(failed)} check(s) failed. "
                f"Staging table dropped, production untouched."
            )

    # ── 6. Promote ────────────────────────────────────────────────
    if load_strategy == "append":
        cursor.execute(f"INSERT INTO {target_table} SELECT * FROM {staging_table}")
    elif load_strategy == "replace":
        cursor.execute(f"DELETE FROM {target_table}")
        cursor.execute(f"INSERT INTO {target_table} SELECT * FROM {staging_table}")
    elif load_strategy == "merge":
        # DuckDB doesn't have MERGE — simulate with DELETE + INSERT
        if merge_keys:
            on_clause = " AND ".join(f"tgt.{k} = src.{k}" for k in merge_keys)
            cursor.execute(
                f"DELETE FROM {target_table} AS tgt "
                f"USING {staging_table} AS src "
                f"WHERE {on_clause}"
            )
        cursor.execute(f"INSERT INTO {target_table} SELECT * FROM {staging_table}")

    cursor.execute(f"SELECT COUNT(*) FROM {target_table}")
    final_count = cursor.fetchone()[0]
    print(f"    Promoted → {target_table} now has {final_count} rows")

    # ── 7. Cleanup ────────────────────────────────────────────────
    cursor.execute(f"DROP TABLE IF EXISTS {staging_table}")

    return {"status": "success", "rows_loaded": rows_loaded, "rows_in_target": final_count}


# ═════════════════════════════════════════════════════════════════════
# Test scenarios
# ═════════════════════════════════════════════════════════════════════

PASS = 0
FAIL = 0
RESULTS = []


def run_test(name: str, fn):
    global PASS, FAIL
    print(f"\n{'─' * 65}")
    print(f"  TEST: {name}")
    print(f"{'─' * 65}")
    try:
        fn()
        print("  ✅ PASSED")
        PASS += 1
        RESULTS.append((name, "PASSED"))
    except Exception as e:
        print(f"  ❌ FAILED: {e}")
        traceback.print_exc()
        FAIL += 1
        RESULTS.append((name, f"FAILED: {e}"))


def test_1_good_data_append():
    """Good data, all checks pass → data promoted via append."""
    conn = duckdb.connect()
    cursor = DuckDBSnowflakeCursor(conn)
    tmpdir = tempfile.mkdtemp()
    parquet = os.path.join(tmpdir, "good.parquet")
    generate_good_parquet(parquet, num_rows=50)

    result = run_pipeline(
        cursor=cursor,
        parquet_path=parquet,
        target_table="orders_prod",
        staging_table="stg_orders",
        checks=[
            RowCountCheck(min=10, max=1000),
            NullCheck(column="order_id", max_fraction=0.0),
            NullCheck(column="customer_id", max_fraction=0.01),
            UniquenessCheck(columns=["order_id"]),
            FreshnessCheck(column="order_ts", max_age_hours=24),
            AcceptedValuesCheck(
                column="status",
                values=["pending", "shipped", "delivered", "cancelled"],
            ),
            CustomSQLCheck(sql="SELECT * FROM {staging_table} WHERE total_amount < 0"),
        ],
        load_strategy="append",
    )
    assert result["status"] == "success", f"Expected success, got {result}"
    assert result["rows_in_target"] == 50, f"Expected 50 rows, got {result['rows_in_target']}"
    shutil.rmtree(tmpdir)
    conn.close()


def test_2_good_data_merge():
    """Good data, merge strategy → data merged on order_id."""
    conn = duckdb.connect()
    cursor = DuckDBSnowflakeCursor(conn)
    tmpdir = tempfile.mkdtemp()
    parquet = os.path.join(tmpdir, "good.parquet")
    generate_good_parquet(parquet, num_rows=30)

    # First load
    result1 = run_pipeline(
        cursor=cursor,
        parquet_path=parquet,
        target_table="orders_merge",
        staging_table="stg_orders_m",
        checks=[RowCountCheck(min=1)],
        load_strategy="append",
    )
    print(f"    First load: {result1['rows_in_target']} rows")

    # Second load (same data — merge should not duplicate)
    result2 = run_pipeline(
        cursor=cursor,
        parquet_path=parquet,
        target_table="orders_merge",
        staging_table="stg_orders_m",
        checks=[RowCountCheck(min=1)],
        load_strategy="merge",
        merge_keys=["order_id"],
    )
    assert result2["rows_in_target"] == 30, (
        f"Merge should keep 30 rows (no dups), got {result2['rows_in_target']}"
    )
    shutil.rmtree(tmpdir)
    conn.close()


def test_3_bad_data_fail():
    """Bad data + on_failure='fail' → RuntimeError raised, production untouched."""
    conn = duckdb.connect()
    cursor = DuckDBSnowflakeCursor(conn)
    tmpdir = tempfile.mkdtemp()
    parquet = os.path.join(tmpdir, "bad.parquet")
    generate_bad_parquet(parquet)

    # Create empty target first
    cursor.execute(f"CREATE TABLE orders_safe AS SELECT * FROM '{parquet}' LIMIT 0")

    try:
        run_pipeline(
            cursor=cursor,
            parquet_path=parquet,
            target_table="orders_safe",
            staging_table="stg_orders_bad",
            checks=[
                NullCheck(column="order_id", max_fraction=0.0),
                UniquenessCheck(columns=["order_id"]),
                AcceptedValuesCheck(
                column="status",
                values=["pending", "shipped", "delivered", "cancelled"],
            ),
                CustomSQLCheck(sql="SELECT * FROM {staging_table} WHERE total_amount < 0"),
            ],
            on_failure="fail",
        )
        raise AssertionError("Should have raised RuntimeError!")
    except RuntimeError as e:
        print(f"    Correctly raised: {e}")

    # Verify production table is still empty
    cursor.execute("SELECT COUNT(*) FROM orders_safe")
    count = cursor.fetchone()[0]
    assert count == 0, f"Production should be empty, has {count} rows"
    print("    Production table confirmed empty (0 rows) — data was protected!")

    shutil.rmtree(tmpdir)
    conn.close()


def test_4_bad_data_warn():
    """Bad data + on_failure='warn' → returns report, doesn't crash."""
    conn = duckdb.connect()
    cursor = DuckDBSnowflakeCursor(conn)
    tmpdir = tempfile.mkdtemp()
    parquet = os.path.join(tmpdir, "bad.parquet")
    generate_bad_parquet(parquet)

    result = run_pipeline(
        cursor=cursor,
        parquet_path=parquet,
        target_table="orders_warn",
        staging_table="stg_orders_w",
        checks=[
            NullCheck(column="order_id", max_fraction=0.0),
            FreshnessCheck(column="order_ts", max_age_hours=24),
        ],
        on_failure="warn",
    )
    assert result["status"] == "quality_check_failed"
    assert result["failed"] == 2, f"Expected 2 failures, got {result['failed']}"
    shutil.rmtree(tmpdir)
    conn.close()


def test_5_empty_data_fail():
    """Empty parquet file → row count check fails."""
    conn = duckdb.connect()
    cursor = DuckDBSnowflakeCursor(conn)
    tmpdir = tempfile.mkdtemp()
    parquet = os.path.join(tmpdir, "empty.parquet")
    generate_empty_parquet(parquet)

    try:
        run_pipeline(
            cursor=cursor,
            parquet_path=parquet,
            target_table="orders_empty",
            staging_table="stg_orders_e",
            checks=[RowCountCheck(min=1)],
            on_failure="fail",
        )
        raise AssertionError("Should have raised RuntimeError!")
    except RuntimeError as e:
        print(f"    Correctly raised: {e}")

    shutil.rmtree(tmpdir)
    conn.close()


# ═════════════════════════════════════════════════════════════════════
# Main
# ═════════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    print("=" * 65)
    print("  SnowflakeDataQualityGateOperator — Local End-to-End Tests")
    print("  Using DuckDB as Snowflake substitute + local parquet as S3")
    print("=" * 65)

    run_test("1. Good data → Append (all 7 checks pass)", test_1_good_data_append)
    run_test("2. Good data → Merge (dedup on order_id)", test_2_good_data_merge)
    run_test("3. Bad data  → Fail (checks block production)", test_3_bad_data_fail)
    run_test("4. Bad data  → Warn (returns report, no crash)", test_4_bad_data_warn)
    run_test("5. Empty data → Fail (row count gate)", test_5_empty_data_fail)

    print(f"\n{'═' * 65}")
    print("  RESULTS SUMMARY")
    print(f"{'═' * 65}")
    for name, status in RESULTS:
        icon = "✅" if status == "PASSED" else "❌"
        print(f"  {icon} {name}: {status}")
    print(f"\n  Total: {PASS} passed, {FAIL} failed out of {PASS + FAIL}")
    print(f"{'═' * 65}")

    sys.exit(0 if FAIL == 0 else 1)
