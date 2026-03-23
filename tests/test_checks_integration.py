"""Tier 2: Integration tests — quality checks execute real SQL against SQLite.

These tests prove that the SQL each check generates is *syntactically
correct* and *logically correct* against actual data, without needing a
Snowflake account.
"""

from __future__ import annotations

from airflow_s3_snowflake_quality.checks import (
    AcceptedValuesCheck,
    CheckStatus,
    CustomSQLCheck,
    FreshnessCheck,
    NullCheck,
    RowCountCheck,
    UniquenessCheck,
)

# ─────────────────────────────────────────────────────────────────────
# Good data (staging_orders — 5 clean rows)
# ─────────────────────────────────────────────────────────────────────


class TestRowCountCheckSQL:
    def test_passes_good_data(self, fake_cursor, fake_staging_table):
        check = RowCountCheck(min=1, max=100)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed
        assert result.details["row_count"] == 5

    def test_exact_boundary(self, fake_cursor, fake_staging_table):
        check = RowCountCheck(min=5, max=5)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed

    def test_fails_min(self, fake_cursor, fake_staging_table):
        check = RowCountCheck(min=100)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.status == CheckStatus.FAILED


class TestNullCheckSQL:
    def test_no_nulls_in_order_id(self, fake_cursor, fake_staging_table):
        check = NullCheck(column="order_id", max_fraction=0.0)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed

    def test_no_nulls_in_customer_id(self, fake_cursor, fake_staging_table):
        check = NullCheck(column="customer_id", max_fraction=0.0)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed


class TestUniquenessCheckSQL:
    def test_order_id_unique(self, fake_cursor, fake_staging_table):
        check = UniquenessCheck(columns=["order_id"])
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed

    def test_status_not_unique(self, fake_cursor, fake_staging_table):
        """status has duplicates (two 'shipped') — should fail."""
        check = UniquenessCheck(columns=["status"])
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.status == CheckStatus.FAILED


class TestFreshnessCheckSQL:
    def test_fresh_data(self, fake_cursor, fake_staging_table):
        check = FreshnessCheck(column="order_ts", max_age_hours=24)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed

    def test_stale_threshold(self, fake_cursor, fake_staging_table):
        """Data is at most 8h old; a 1h threshold should fail."""
        check = FreshnessCheck(column="order_ts", max_age_hours=0.5)
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.status == CheckStatus.FAILED


class TestAcceptedValuesCheckSQL:
    def test_all_statuses_valid(self, fake_cursor, fake_staging_table):
        check = AcceptedValuesCheck(
            column="status",
            values=["pending", "shipped", "delivered", "cancelled"],
        )
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed

    def test_missing_status_value(self, fake_cursor, fake_staging_table):
        """Whitelist omits 'cancelled' — should catch it."""
        check = AcceptedValuesCheck(
            column="status",
            values=["pending", "shipped", "delivered"],
        )
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.status == CheckStatus.FAILED
        assert "cancelled" in result.details["unexpected_values"]


class TestCustomSQLCheckSQL:
    def test_no_negative_amounts(self, fake_cursor, fake_staging_table):
        check = CustomSQLCheck(
            sql="SELECT * FROM {staging_table} WHERE total_amount < 0",
            name="no_negatives",
        )
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.passed

    def test_detects_zero_amount(self, fake_cursor, fake_staging_table):
        """One row has total_amount=0.00 — custom check should find it."""
        check = CustomSQLCheck(
            sql="SELECT * FROM {staging_table} WHERE total_amount = 0",
            name="no_zero_orders",
        )
        result = check.validate(fake_cursor, fake_staging_table)
        assert result.status == CheckStatus.FAILED
        assert result.details["violating_row_count"] == 1


# ─────────────────────────────────────────────────────────────────────
# Bad data (staging_orders_bad — intentionally broken rows)
# ─────────────────────────────────────────────────────────────────────

BAD_TABLE = "staging_orders_bad"


class TestBadDataDetection:
    """Prove that checks actually catch real data problems."""

    def test_catches_null_order_id(self, fake_cursor_bad):
        check = NullCheck(column="order_id", max_fraction=0.0)
        result = check.validate(fake_cursor_bad, BAD_TABLE)
        assert result.status == CheckStatus.FAILED
        assert result.details["null_fraction"] == 0.25  # 1 out of 4

    def test_catches_null_customer_id(self, fake_cursor_bad):
        check = NullCheck(column="customer_id", max_fraction=0.0)
        result = check.validate(fake_cursor_bad, BAD_TABLE)
        assert result.status == CheckStatus.FAILED
        assert result.details["nulls"] == 2

    def test_catches_duplicate_order_id(self, fake_cursor_bad):
        check = UniquenessCheck(columns=["order_id"])
        result = check.validate(fake_cursor_bad, BAD_TABLE)
        assert result.status == CheckStatus.FAILED

    def test_catches_invalid_status(self, fake_cursor_bad):
        check = AcceptedValuesCheck(
            column="status",
            values=["pending", "shipped", "delivered", "cancelled"],
        )
        result = check.validate(fake_cursor_bad, BAD_TABLE)
        assert result.status == CheckStatus.FAILED
        assert "INVALID" in result.details["unexpected_values"]

    def test_catches_stale_data(self, fake_cursor_bad):
        check = FreshnessCheck(column="order_ts", max_age_hours=24)
        result = check.validate(fake_cursor_bad, BAD_TABLE)
        assert result.status == CheckStatus.FAILED
        assert result.details["age_hours"] > 70

    def test_catches_negative_amounts(self, fake_cursor_bad):
        check = CustomSQLCheck(
            sql="SELECT * FROM {staging_table} WHERE total_amount < 0",
            name="no_negatives",
        )
        result = check.validate(fake_cursor_bad, BAD_TABLE)
        assert result.status == CheckStatus.FAILED
        assert result.details["violating_row_count"] == 1


class TestMultipleChecksPipeline:
    """Simulate running a full check suite — the way the operator does it."""

    def test_all_pass_on_good_data(self, fake_cursor, fake_staging_table):
        checks = [
            RowCountCheck(min=1, max=1000),
            NullCheck(column="order_id", max_fraction=0.0),
            UniquenessCheck(columns=["order_id"]),
            FreshnessCheck(column="order_ts", max_age_hours=24),
            AcceptedValuesCheck(
                column="status",
                values=["pending", "shipped", "delivered", "cancelled"],
            ),
            CustomSQLCheck(
                sql="SELECT * FROM {staging_table} WHERE total_amount < 0",
            ),
        ]
        results = [c.validate(fake_cursor, fake_staging_table) for c in checks]
        assert all(r.passed for r in results), (
            f"Expected all to pass, failures: "
            f"{[r.message for r in results if not r.passed]}"
        )

    def test_multiple_fail_on_bad_data(self, fake_cursor_bad):
        checks = [
            NullCheck(column="order_id", max_fraction=0.0),
            UniquenessCheck(columns=["order_id"]),
            AcceptedValuesCheck(
                column="status",
                values=["pending", "shipped", "delivered", "cancelled"],
            ),
            CustomSQLCheck(
                sql="SELECT * FROM {staging_table} WHERE total_amount < 0",
            ),
        ]
        results = [c.validate(fake_cursor_bad, BAD_TABLE) for c in checks]
        failed = [r for r in results if not r.passed]
        assert len(failed) == 4, f"Expected 4 failures, got {len(failed)}"
