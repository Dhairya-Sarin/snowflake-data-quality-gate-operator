"""Accepted-values quality check."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult, CheckStatus


class AcceptedValuesCheck(BaseCheck):
    """Verify that every value in a column belongs to an allowed set.

    Parameters
    ----------
    column : str
        Column to inspect.
    values : list[str | int | float]
        Whitelist of acceptable values.
    """

    def __init__(self, column: str, values: Sequence[str | int | float]) -> None:
        if not values:
            raise ValueError("`values` whitelist must not be empty.")
        self.column = column
        self.values = list(values)

    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        placeholders = ", ".join(f"'{v}'" if isinstance(v, str) else str(v) for v in self.values)
        sql = (
            f"SELECT DISTINCT {self.column} "
            f"FROM {staging_table} "
            f"WHERE {self.column} NOT IN ({placeholders}) "
            f"AND {self.column} IS NOT NULL "
            f"LIMIT 20"
        )
        cursor.execute(sql)
        unexpected = [row[0] for row in cursor.fetchall()]

        if unexpected:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=(
                    f"Accepted-values check failed on '{self.column}': "
                    f"found unexpected values {unexpected[:10]}."
                ),
                details={
                    "column": self.column,
                    "unexpected_values": unexpected,
                    "allowed_values": self.values,
                },
            )

        return CheckResult(
            check_name=self.name,
            status=CheckStatus.PASSED,
            message=f"Accepted-values check passed on '{self.column}'.",
            details={"column": self.column, "allowed_values": self.values},
        )
