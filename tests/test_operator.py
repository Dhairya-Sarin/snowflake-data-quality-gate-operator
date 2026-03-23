"""Tests for SnowflakeDataQualityGateOperator."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from airflow_s3_snowflake_quality.checks import RowCountCheck
from airflow_s3_snowflake_quality.operators.snowflake_quality import (
    SnowflakeDataQualityGateOperator,
)


@pytest.fixture()
def base_kwargs():
    return {
        "task_id": "test_load",
        "source_path": "s3://my-bucket/raw/orders/",
        "file_format": "PARQUET",
        "snowflake_conn_id": "snow_default",
        "target_database": "ANALYTICS",
        "target_schema": "PUBLIC",
        "target_table": "ORDERS",
    }


class TestOperatorInit:
    def test_raises_if_merge_without_keys(self, base_kwargs):
        with pytest.raises(ValueError, match="merge_keys"):
            SnowflakeDataQualityGateOperator(load_strategy="merge", **base_kwargs)

    def test_valid_init(self, base_kwargs):
        op = SnowflakeDataQualityGateOperator(
            quality_checks=[RowCountCheck(min=1)],
            **base_kwargs,
        )
        assert op.source_path == "s3://my-bucket/raw/orders/"
        assert len(op.quality_checks) == 1

    def test_gcs_source_path(self, base_kwargs):
        base_kwargs["source_path"] = "gcs://my-bucket/raw/orders/"
        op = SnowflakeDataQualityGateOperator(**base_kwargs)
        assert op.source_path.startswith("gcs://")

    def test_azure_source_path(self, base_kwargs):
        base_kwargs["source_path"] = "azure://container/raw/orders/"
        op = SnowflakeDataQualityGateOperator(**base_kwargs)
        assert op.source_path.startswith("azure://")


class TestOperatorExecution:
    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_execute_success(self, MockHook, base_kwargs):
        mock_hook = MockHook.return_value
        mock_cursor = MagicMock()
        mock_hook.get_cursor.return_value = mock_cursor
        mock_hook.staging_table = "DB.SCH.__stg_ORDERS_abc"
        mock_hook.copy_into_staging.return_value = 500
        mock_hook.promote_append.return_value = 500
        mock_cursor.fetchone.return_value = (500,)

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[RowCountCheck(min=100)],
            **base_kwargs,
        )
        result = op.execute(context={})

        assert result["status"] == "success"
        assert result["rows_promoted"] == 500
        mock_hook.promote_append.assert_called_once()
        mock_hook.drop_staging_table.assert_called_once()

    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_execute_failure_raises(self, MockHook, base_kwargs):
        mock_hook = MockHook.return_value
        mock_cursor = MagicMock()
        mock_hook.get_cursor.return_value = mock_cursor
        mock_hook.staging_table = "DB.SCH.__stg_ORDERS_abc"
        mock_hook.copy_into_staging.return_value = 5
        mock_cursor.fetchone.return_value = (5,)

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[RowCountCheck(min=1000)],
            on_failure="fail",
            **base_kwargs,
        )

        with pytest.raises(RuntimeError, match="Quality checks failed"):
            op.execute(context={})

        mock_hook.drop_staging_table.assert_called_once()

    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_execute_warn_continues(self, MockHook, base_kwargs):
        mock_hook = MockHook.return_value
        mock_cursor = MagicMock()
        mock_hook.get_cursor.return_value = mock_cursor
        mock_hook.staging_table = "DB.SCH.__stg_ORDERS_abc"
        mock_hook.copy_into_staging.return_value = 5
        mock_cursor.fetchone.return_value = (5,)

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[RowCountCheck(min=1000)],
            on_failure="warn",
            **base_kwargs,
        )

        result = op.execute(context={})
        assert result["status"] == "quality_check_failed"
        mock_hook.drop_staging_table.assert_called_once()
