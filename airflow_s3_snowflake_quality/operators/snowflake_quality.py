"""Snowflake quality-gate operator — loads from any cloud storage."""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from typing import Any, Literal

from airflow.models import BaseOperator

from airflow_s3_snowflake_quality.checks.base import BaseCheck, CheckResult
from airflow_s3_snowflake_quality.hooks.snowflake_staging import SnowflakeStagingHook

log = logging.getLogger(__name__)


class SnowflakeDataQualityGateOperator(BaseOperator):
    """Load data from cloud storage into Snowflake with a quality-check gate.

    Works with **any** storage backend that Snowflake supports:
    S3, GCS, and Azure Blob — just pass the appropriate ``source_path``.

    **Pipeline flow:**

    1. Create a transient Snowflake staging table.
    2. ``COPY INTO`` the staging table from cloud storage.
    3. Run every quality check against the staged data.
    4. If **all** checks pass → promote to production table.
    5. If **any** check fails → fail / warn.

    Parameters
    ----------
    source_path : str
        Full cloud storage path. Supports Jinja templating. Examples:
        - ``s3://bucket/prefix/dt={{ ds }}/``
        - ``gcs://bucket/prefix/dt={{ ds }}/``
        - ``azure://container/prefix/``
    file_format : str
        Snowflake file format: ``PARQUET``, ``CSV``, ``JSON``, etc.
    snowflake_conn_id : str
        Airflow connection ID for Snowflake.
    target_database : str
        Target Snowflake database.
    target_schema : str
        Target Snowflake schema.
    target_table : str
        Target Snowflake table.
    load_strategy : ``"append"`` | ``"replace"`` | ``"merge"``
        How to promote staged data into the target table.
    quality_checks : list[BaseCheck]
        Quality checks to execute against the staging table.
    merge_keys : list[str] | None
        Required when ``load_strategy="merge"``.
    on_failure : ``"fail"`` | ``"warn"``
        Behaviour when quality checks fail.
    storage_integration : str | None
        Snowflake storage integration name (recommended for production).
    copy_options : str
        Additional ``COPY INTO`` options.
    """

    template_fields: Sequence[str] = ("source_path",)

    def __init__(
        self,
        *,
        source_path: str,
        file_format: str,
        snowflake_conn_id: str,
        target_database: str,
        target_schema: str,
        target_table: str,
        load_strategy: Literal["append", "replace", "merge"] = "append",
        quality_checks: list[BaseCheck] | None = None,
        merge_keys: list[str] | None = None,
        on_failure: Literal["fail", "warn"] = "fail",
        storage_integration: str | None = None,
        copy_options: str = "",
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)

        if load_strategy == "merge" and not merge_keys:
            raise ValueError("`merge_keys` is required when load_strategy='merge'.")

        self.source_path = source_path
        self.file_format = file_format
        self.snowflake_conn_id = snowflake_conn_id
        self.target_database = target_database
        self.target_schema = target_schema
        self.target_table = target_table
        self.load_strategy = load_strategy
        self.quality_checks = quality_checks or []
        self.merge_keys = merge_keys
        self.on_failure = on_failure
        self.storage_integration = storage_integration
        self.copy_options = copy_options

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def execute(self, context: Any) -> dict[str, Any]:
        staging_hook = SnowflakeStagingHook(
            snowflake_conn_id=self.snowflake_conn_id,
            target_database=self.target_database,
            target_schema=self.target_schema,
            target_table=self.target_table,
        )
        cursor = staging_hook.get_cursor()

        try:
            # ── 1. Stage ──────────────────────────────────────────────
            staging_hook.create_staging_table(cursor)
            rows_loaded = staging_hook.copy_into_staging(
                cursor=cursor,
                source_path=self.source_path,
                file_format=self.file_format,
                storage_integration=self.storage_integration,
                copy_options=self.copy_options,
            )
            log.info("Staged %d rows from %s", rows_loaded, self.source_path)

            # ── 2. Validate ───────────────────────────────────────────
            results = self._run_checks(cursor, staging_hook.staging_table)
            failed = [r for r in results if not r.passed]

            if failed:
                return self._handle_failure(failed, results)

            # ── 3. Promote ────────────────────────────────────────────
            promoted = self._promote(cursor, staging_hook)
            log.info("Promoted %d rows via '%s'.", promoted, self.load_strategy)

            return {
                "status": "success",
                "source_path": self.source_path,
                "rows_loaded": rows_loaded,
                "rows_promoted": promoted,
                "checks": [self._result_to_dict(r) for r in results],
            }

        finally:
            # ── 4. Cleanup ────────────────────────────────────────────
            staging_hook.drop_staging_table(cursor)
            cursor.close()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _run_checks(
        self, cursor: Any, staging_table: str
    ) -> list[CheckResult]:
        results: list[CheckResult] = []
        for check in self.quality_checks:
            log.info("Running check: %s", check.name)
            result = check.validate(cursor, staging_table)
            log.info(
                "  %s – %s: %s",
                result.status.value.upper(),
                result.check_name,
                result.message,
            )
            results.append(result)
        return results

    def _promote(self, cursor: Any, hook: SnowflakeStagingHook) -> int:
        if self.load_strategy == "append":
            return hook.promote_append(cursor)
        if self.load_strategy == "replace":
            return hook.promote_replace(cursor)
        if self.load_strategy == "merge":
            return hook.promote_merge(cursor, self.merge_keys)  # type: ignore[arg-type]
        raise ValueError(f"Unknown load_strategy: {self.load_strategy}")

    def _handle_failure(
        self,
        failed: list[CheckResult],
        all_results: list[CheckResult],
    ) -> dict[str, Any]:
        report = {
            "status": "quality_check_failed",
            "source_path": self.source_path,
            "failed_checks": [self._result_to_dict(r) for r in failed],
            "all_checks": [self._result_to_dict(r) for r in all_results],
        }
        log.error(
            "Quality gate FAILED – %d/%d checks failed:\n%s",
            len(failed),
            len(all_results),
            json.dumps(report, indent=2),
        )

        if self.on_failure == "warn":
            log.warning("Quality checks failed but on_failure='warn'; continuing.")
            return report

        # default: "fail"
        raise RuntimeError(
            "Quality checks failed: "
            + "; ".join(r.message for r in failed)
        )

    @staticmethod
    def _result_to_dict(result: CheckResult) -> dict[str, Any]:
        return {
            "check": result.check_name,
            "status": result.status.value,
            "message": result.message,
            "details": result.details,
        }
