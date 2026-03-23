"""Base classes for data quality checks."""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CheckStatus(Enum):
    """Result status of a quality check."""

    PASSED = "passed"
    FAILED = "failed"
    WARNING = "warning"


@dataclass
class CheckResult:
    """Container for the outcome of a single quality check."""

    check_name: str
    status: CheckStatus
    message: str
    details: dict[str, Any] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        return self.status == CheckStatus.PASSED


class BaseCheck(abc.ABC):
    """Abstract base class for all quality checks.

    Every check receives a Snowflake cursor and the fully-qualified name
    of the staging table, then returns a ``CheckResult``.
    """

    @property
    def name(self) -> str:
        return self.__class__.__name__

    @abc.abstractmethod
    def validate(self, cursor: Any, staging_table: str) -> CheckResult:
        """Run the check against *staging_table* and return a result.

        Parameters
        ----------
        cursor:
            An active Snowflake database cursor.
        staging_table:
            Fully-qualified staging table name
            (e.g. ``"ANALYTICS.STAGING.STG_ORDERS_abc123"``).

        Returns
        -------
        CheckResult
        """

    def _execute_scalar(self, cursor: Any, sql: str) -> Any:
        """Execute *sql* and return the first column of the first row."""
        cursor.execute(sql)
        row = cursor.fetchone()
        return row[0] if row else None
