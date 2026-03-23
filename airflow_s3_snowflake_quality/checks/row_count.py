"""Row-count quality check."""

from __future__ import annotations

from typing import Any

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult, CheckStatus


class RowCountCheck(BaseCheck):
    """Ensure the staged data has a reasonable number of rows.

    Parameters
    ----------
    min : int | None
        Minimum expected row count (inclusive).
    max : int | None
        Maximum expected row count (inclusive).
    """

    def __init__(self, min: int | None = None, max: int | None = None) -> None:
        if min is None and max is None:
            raise ValueError("At least one of `min` or `max` must be specified.")
        self.min = min
        self.max = max

    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        count = self._execute_scalar(cursor, f"SELECT COUNT(*) FROM {staging_table}")

        failures: list[str] = []
        if self.min is not None and count < self.min:
            failures.append(f"count {count} < min {self.min}")
        if self.max is not None and count > self.max:
            failures.append(f"count {count} > max {self.max}")

        if failures:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=f"Row count check failed: {'; '.join(failures)}",
                details={"row_count": count, "min": self.min, "max": self.max},
            )

        return CheckResult(
            check_name=self.name,
            status=CheckStatus.PASSED,
            message=f"Row count {count} within expected range.",
            details={"row_count": count, "min": self.min, "max": self.max},
        )
