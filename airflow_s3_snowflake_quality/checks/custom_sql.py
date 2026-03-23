"""Custom SQL quality check."""

from __future__ import annotations

from typing import Any

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult, CheckStatus


class CustomSQLCheck(BaseCheck):
    """Run an arbitrary SQL query that should return **zero rows** to pass.

    Use the ``{staging_table}`` placeholder in your SQL; it will be
    replaced with the actual staging table name at runtime.

    Parameters
    ----------
    sql : str
        SQL query containing ``{staging_table}`` placeholder.
    name : str | None
        Optional human-readable name for logging.
    """

    def __init__(self, sql: str, name: str | None = None) -> None:
        self.sql = sql
        self._name = name or "CustomSQLCheck"

    @property
    def name(self) -> str:  # type: ignore[override]
        return self._name

    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        rendered = self.sql.replace("{staging_table}", staging_table)
        cursor.execute(rendered)
        bad_rows = cursor.fetchall()

        if bad_rows:
            return CheckResult(
                check_name=self.name,
                status=CheckStatus.FAILED,
                message=(
                    f"Custom SQL check '{self.name}' failed: "
                    f"query returned {len(bad_rows)} row(s)."
                ),
                details={
                    "sql": rendered,
                    "violating_row_count": len(bad_rows),
                    "sample": [list(r) for r in bad_rows[:5]],
                },
            )

        return CheckResult(
            check_name=self.name,
            status=CheckStatus.PASSED,
            message=f"Custom SQL check '{self.name}' passed (0 violating rows).",
            details={"sql": rendered},
        )
