"""Shared test fixtures for unit, hook, and integration tests."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

# ─────────────────────────────────────────────────────────────────────
# TIER 1: Pure mocks (no external deps at all)
# ─────────────────────────────────────────────────────────────────────

@pytest.fixture()
def mock_cursor():
    """MagicMock that behaves like a Snowflake DB-API cursor."""
    cursor = MagicMock()
    cursor.rowcount = 0
    return cursor


@pytest.fixture()
def staging_table() -> str:
    return "ANALYTICS.STAGING.__stg_ORDERS_abc12345"


@pytest.fixture()
def base_operator_kwargs():
    """Minimal valid kwargs to construct SnowflakeDataQualityGateOperator."""
    return {
        "task_id": "test_load",
        "source_path": "s3://my-bucket/raw/orders/",
        "file_format": "PARQUET",
        "snowflake_conn_id": "snow_default",
        "target_database": "ANALYTICS",
        "target_schema": "PUBLIC",
        "target_table": "ORDERS",
    }


# ─────────────────────────────────────────────────────────────────────
# TIER 2: SQLite-backed "fake Snowflake" for realistic SQL testing
# ─────────────────────────────────────────────────────────────────────

class FakeCursor:
    """A thin wrapper around sqlite3 that mimics a Snowflake cursor.

    This lets quality checks run real SQL against a real (in-memory)
    database so we can verify the generated SQL is correct — not just
    that the mock was called with the right args.
    """

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._cursor = conn.cursor()
        self.rowcount = 0
        self._last_results: list = []

    def execute(self, sql: str) -> None:
        # SQLite doesn't support DESCRIBE TABLE — fake it
        if sql.strip().upper().startswith("DESCRIBE TABLE"):
            table = sql.strip().split()[-1]
            self._cursor.execute(f"PRAGMA table_info({table})")
            rows = self._cursor.fetchall()
            # Snowflake DESCRIBE returns col name as first element
            self._last_results = [(r[1],) + ("VARCHAR",) * 8 for r in rows]
            self.rowcount = len(self._last_results)
            return

        self._cursor.execute(sql)
        self.rowcount = self._cursor.rowcount
        self._last_results = self._cursor.fetchall()

    def fetchone(self):
        return self._last_results[0] if self._last_results else None

    def fetchall(self):
        return self._last_results

    def close(self):
        self._cursor.close()


@pytest.fixture()
def sqlite_db():
    """In-memory SQLite database with a sample ORDERS table pre-loaded."""
    conn = sqlite3.connect(":memory:")
    conn.execute("""
        CREATE TABLE staging_orders (
            order_id    TEXT,
            customer_id TEXT,
            order_ts    TEXT,
            status      TEXT,
            total_amount REAL
        )
    """)
    now = datetime.now(tz=timezone.utc)
    rows = [
        ("ORD-001", "CUST-A", (now - timedelta(hours=2)).isoformat(), "shipped", 99.99),
        ("ORD-002", "CUST-B", (now - timedelta(hours=5)).isoformat(), "pending", 149.50),
        ("ORD-003", "CUST-C", (now - timedelta(hours=1)).isoformat(), "delivered", 29.00),
        ("ORD-004", "CUST-A", (now - timedelta(hours=8)).isoformat(), "cancelled", 0.00),
        ("ORD-005", "CUST-D", (now - timedelta(hours=3)).isoformat(), "shipped", 210.75),
    ]
    conn.executemany("INSERT INTO staging_orders VALUES (?, ?, ?, ?, ?)", rows)
    conn.commit()
    yield conn
    conn.close()


@pytest.fixture()
def fake_cursor(sqlite_db):
    """FakeCursor backed by the sqlite_db fixture."""
    return FakeCursor(sqlite_db)


@pytest.fixture()
def fake_staging_table() -> str:
    """Table name that matches the sqlite_db fixture."""
    return "staging_orders"


@pytest.fixture()
def sqlite_db_with_bad_data():
    """SQLite database containing rows that should fail quality checks."""
    conn = sqlite3.connect(":memory:")
    conn.execute("""
        CREATE TABLE staging_orders_bad (
            order_id    TEXT,
            customer_id TEXT,
            order_ts    TEXT,
            status      TEXT,
            total_amount REAL
        )
    """)
    old_ts = (datetime.now(tz=timezone.utc) - timedelta(hours=72)).isoformat()
    rows = [
        ("ORD-001", None,     old_ts, "shipped",  99.99),
        ("ORD-001", "CUST-B", old_ts, "INVALID",  -10.00),  # dup ID, bad status, negative $
        ("ORD-003", None,     old_ts, "unknown",  50.00),
        (None,      "CUST-C", old_ts, "pending",  25.00),   # null order_id
    ]
    conn.executemany("INSERT INTO staging_orders_bad VALUES (?, ?, ?, ?, ?)", rows)
    conn.commit()
    yield conn
    conn.close()


@pytest.fixture()
def fake_cursor_bad(sqlite_db_with_bad_data):
    return FakeCursor(sqlite_db_with_bad_data)
