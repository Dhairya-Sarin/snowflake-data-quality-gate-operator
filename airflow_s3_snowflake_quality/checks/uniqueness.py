"""Uniqueness quality check."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult, CheckStatus


class UniquenessCheck(BaseCheck):
    """Verify that a column (or composite key) contains only unique values.

    Parameters
    ----------
    columns : list[str]
        One or more column names that should be jointly unique.
    """

    def __init__(self, columns: Sequence[str]) -> None:
        if not columns:
            raise ValueError("At least one column must be specified.")
        self.columns = list(columns)

    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        cols = ", ".join(self.columns)
        sql = (
            f"SELECT {cols}, COUNT(*) AS cnt "
            f"FROM {staging_table} "
            f"GROUP BY {cols} "
            f"HAVING COUNT(*) > 1 "
            f"LIMIT 10"
        )
        cursor.execute(sql)
        duplicates = cursor.fetchall()

        if duplicates:
            sample = [dict(zip(self.columns + ["count"], row)) for row in duplicates]
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=(
                    f"Uniqueness check failed on ({cols}): "
                    f"found {len(duplicates)}+ duplicate groups."
                ),
                details={"columns": self.columns, "sample_duplicates": sample},
            )

        return CheckResult(
            check_name=self.name,
            status=CheckStatus.PASSED,
            message=f"Uniqueness check passed on ({cols}).",
            details={"columns": self.columns},
        )
