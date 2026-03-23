"""Tests for all quality check classes."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from airflow_s3_snowflake_quality.checks import (
    AcceptedValuesCheck,
    CheckStatus,
    CustomSQLCheck,
    FreshnessCheck,
    NullCheck,
    RowCountCheck,
    UniquenessCheck,
)

# ── RowCountCheck ─────────────────────────────────────────────────────


class TestRowCountCheck:
    def test_passes_within_range(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (5000,)
        check = RowCountCheck(min=1000, max=10000)
        result = check.validate(mock_cursor, staging_table)
        assert result.passed

    def test_fails_below_min(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (50,)
        check = RowCountCheck(min=1000)
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED

    def test_fails_above_max(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (50000,)
        check = RowCountCheck(max=10000)
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED

    def test_raises_if_no_bounds(self):
        with pytest.raises(ValueError):
            RowCountCheck()


# ── NullCheck ─────────────────────────────────────────────────────────


class TestNullCheck:
    def test_passes_no_nulls(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (1000, 0)
        check = NullCheck(column="order_id", max_fraction=0.0)
        result = check.validate(mock_cursor, staging_table)
        assert result.passed

    def test_fails_too_many_nulls(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (1000, 200)
        check = NullCheck(column="email", max_fraction=0.05)
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED
        assert result.details["null_fraction"] == 0.2

    def test_warns_on_empty_table(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (0, 0)
        check = NullCheck(column="id", max_fraction=0.0)
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.WARNING


# ── UniquenessCheck ───────────────────────────────────────────────────


class TestUniquenessCheck:
    def test_passes_all_unique(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = []
        check = UniquenessCheck(columns=["order_id"])
        result = check.validate(mock_cursor, staging_table)
        assert result.passed

    def test_fails_with_duplicates(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = [("ORD-001", 3), ("ORD-002", 2)]
        check = UniquenessCheck(columns=["order_id"])
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED
        assert len(result.details["sample_duplicates"]) == 2

    def test_raises_on_empty_columns(self):
        with pytest.raises(ValueError):
            UniquenessCheck(columns=[])


# ── FreshnessCheck ────────────────────────────────────────────────────


class TestFreshnessCheck:
    def test_passes_recent_data(self, mock_cursor, staging_table):
        recent = datetime.now(tz=timezone.utc) - timedelta(hours=2)
        mock_cursor.fetchone.return_value = (recent,)
        check = FreshnessCheck(column="order_ts", max_age_hours=24)
        result = check.validate(mock_cursor, staging_table)
        assert result.passed

    def test_fails_stale_data(self, mock_cursor, staging_table):
        old = datetime.now(tz=timezone.utc) - timedelta(hours=48)
        mock_cursor.fetchone.return_value = (old,)
        check = FreshnessCheck(column="order_ts", max_age_hours=24)
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED

    def test_fails_all_null(self, mock_cursor, staging_table):
        mock_cursor.fetchone.return_value = (None,)
        check = FreshnessCheck(column="order_ts")
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED


# ── AcceptedValuesCheck ───────────────────────────────────────────────


class TestAcceptedValuesCheck:
    def test_passes_all_valid(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = []
        check = AcceptedValuesCheck(column="status", values=["active", "inactive"])
        result = check.validate(mock_cursor, staging_table)
        assert result.passed

    def test_fails_unexpected_values(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = [("deleted",), ("unknown",)]
        check = AcceptedValuesCheck(column="status", values=["active", "inactive"])
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED


# ── CustomSQLCheck ────────────────────────────────────────────────────


class TestCustomSQLCheck:
    def test_passes_no_violations(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = []
        check = CustomSQLCheck(
            sql="SELECT * FROM {staging_table} WHERE amount < 0",
            name="no_negative_amounts",
        )
        result = check.validate(mock_cursor, staging_table)
        assert result.passed

    def test_fails_with_violations(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = [(-10,), (-5,)]
        check = CustomSQLCheck(
            sql="SELECT * FROM {staging_table} WHERE amount < 0",
        )
        result = check.validate(mock_cursor, staging_table)
        assert result.status == CheckStatus.FAILED

    def test_substitutes_staging_table(self, mock_cursor, staging_table):
        mock_cursor.fetchall.return_value = []
        check = CustomSQLCheck(sql="SELECT 1 FROM {staging_table} LIMIT 0")
        check.validate(mock_cursor, staging_table)
        executed_sql = mock_cursor.execute.call_args[0][0]
        assert staging_table in executed_sql
        assert "{staging_table}" not in executed_sql
