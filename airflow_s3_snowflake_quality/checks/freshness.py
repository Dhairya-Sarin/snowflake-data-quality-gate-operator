"""Freshness quality check."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult, CheckStatus


class FreshnessCheck(BaseCheck):
    """Verify that a timestamp column contains sufficiently recent data.

    Parameters
    ----------
    column : str
        Timestamp / datetime column to inspect.
    max_age_hours : float
        Maximum allowed age (in hours) of the most recent value.
    """

    def __init__(self, column: str, max_age_hours: float = 24.0) -> None:
        self.column = column
        self.max_age_hours = max_age_hours

    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        sql = f"SELECT MAX({self.column}) FROM {staging_table}"
        max_ts = self._execute_scalar(cursor, sql)

        if max_ts is None:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=f"Freshness check failed: '{self.column}' is entirely NULL.",
                details={"column": self.column, "max_value": None},
            )

        if isinstance(max_ts, str):
            max_ts = datetime.fromisoformat(max_ts)

        now = datetime.now(tz=timezone.utc)
        if max_ts.tzinfo is None:
            max_ts = max_ts.replace(tzinfo=timezone.utc)

        age_hours = (now - max_ts).total_seconds() / 3600.0

        if age_hours > self.max_age_hours:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=(
                    f"Freshness check failed on '{self.column}': "
                    f"latest value is {age_hours:.1f}h old (max {self.max_age_hours}h)."
                ),
                details={
                    "column": self.column,
                    "max_value": str(max_ts),
                    "age_hours": round(age_hours, 2),
                    "max_age_hours": self.max_age_hours,
                },
            )

        return CheckResult(
            check_name=self.name,
            status=CheckStatus.PASSED,
            message=(
                f"Freshness check passed on '{self.column}': "
                f"latest value is {age_hours:.1f}h old."
            ),
            details={
                "column": self.column,
                "max_value": str(max_ts),
                "age_hours": round(age_hours, 2),
                "max_age_hours": self.max_age_hours,
            },
        )
