"""Null-rate quality check."""

from __future__ import annotations

from typing import Any

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult, CheckStatus


class NullCheck(BaseCheck):
    """Verify that a column's null fraction does not exceed a threshold.

    Parameters
    ----------
    column : str
        Column name to inspect.
    max_fraction : float
        Maximum allowed fraction of NULL values (0.0 = no nulls, 1.0 = all nulls).
    """

    def __init__(self, column: str, max_fraction: float = 0.0) -> None:
        if not 0.0 <= max_fraction <= 1.0:
            raise ValueError("`max_fraction` must be between 0.0 and 1.0.")
        self.column = column
        self.max_fraction = max_fraction

    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        sql = (
            f"SELECT COUNT(*) AS total, "
            f"SUM(CASE WHEN {self.column} IS NULL THEN 1 ELSE 0 END) AS nulls "
            f"FROM {staging_table}"
        )
        cursor.execute(sql)
        row = cursor.fetchone()
        total, nulls = row[0], row[1]

        if total == 0:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.WARNING,
                message=f"No rows in staging table; null check on '{self.column}' skipped.",
                details={"column": self.column, "total": 0, "nulls": 0},
            )

        null_fraction = nulls / total

        if null_fraction > self.max_fraction:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=(
                    f"Null check failed on '{self.column}': "
                    f"{null_fraction:.2%} nulls (max {self.max_fraction:.2%})."
                ),
                details={
                    "column": self.column,
                    "null_fraction": null_fraction,
                    "max_fraction": self.max_fraction,
                    "total": total,
                    "nulls": nulls,
                },
            )

        return CheckResult(
            check_name=self.name,
            status=CheckStatus.PASSED,
            message=(
                f"Null check passed on '{self.column}': "
                f"{null_fraction:.2%} nulls (max {self.max_fraction:.2%})."
            ),
            details={
                "column": self.column,
                "null_fraction": null_fraction,
                "max_fraction": self.max_fraction,
                "total": total,
                "nulls": nulls,
            },
        )
