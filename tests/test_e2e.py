"""End-to-end operator tests using real checks against SQLite + mocked hook."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from airflow_s3_snowflake_quality.checks import (
    AcceptedValuesCheck,
    CustomSQLCheck,
    FreshnessCheck,
    NullCheck,
    RowCountCheck,
    UniquenessCheck,
)
from airflow_s3_snowflake_quality.operators.snowflake_quality import (
    SnowflakeDataQualityGateOperator,
)


@pytest.fixture()
def base_kwargs():
    return {
        "task_id": "e2e_test",
        "source_path": "s3://test-bucket/raw/orders/dt=2024-01-15/",
        "file_format": "PARQUET",
        "snowflake_conn_id": "snow_test",
        "target_database": "ANALYTICS",
        "target_schema": "PUBLIC",
        "target_table": "ORDERS",
    }


class TestEndToEndSuccess:
    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_full_pipeline_append(
        self, MockHook, base_kwargs, fake_cursor, fake_staging_table
    ):
        mock_hook = MockHook.return_value
        mock_hook.get_cursor.return_value = fake_cursor
        mock_hook.staging_table = fake_staging_table
        mock_hook.copy_into_staging.return_value = 5
        mock_hook.promote_append.return_value = 5

        op = SnowflakeDataQualityGateOperator(
            load_strategy="append",
            quality_checks=[
                RowCountCheck(min=1, max=100),
                NullCheck(column="order_id", max_fraction=0.0),
                UniquenessCheck(columns=["order_id"]),
                FreshnessCheck(column="order_ts", max_age_hours=24),
                AcceptedValuesCheck(
                    column="status",
                    values=["pending", "shipped", "delivered", "cancelled"],
                ),
                CustomSQLCheck(
                    sql="SELECT * FROM {staging_table} WHERE total_amount < 0",
                ),
            ],
            **base_kwargs,
        )

        result = op.execute(context={})

        assert result["status"] == "success"
        assert result["rows_promoted"] == 5
        assert len(result["checks"]) == 6
        assert all(c["status"] == "passed" for c in result["checks"])
        mock_hook.promote_append.assert_called_once()
        mock_hook.drop_staging_table.assert_called_once()

    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_full_pipeline_merge(
        self, MockHook, base_kwargs, fake_cursor, fake_staging_table
    ):
        mock_hook = MockHook.return_value
        mock_hook.get_cursor.return_value = fake_cursor
        mock_hook.staging_table = fake_staging_table
        mock_hook.copy_into_staging.return_value = 5
        mock_hook.promote_merge.return_value = 5

        op = SnowflakeDataQualityGateOperator(
            load_strategy="merge",
            merge_keys=["order_id"],
            quality_checks=[RowCountCheck(min=1)],
            **base_kwargs,
        )

        result = op.execute(context={})
        assert result["status"] == "success"
        mock_hook.promote_merge.assert_called_once()

    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_gcs_source_path(
        self, MockHook, base_kwargs, fake_cursor, fake_staging_table
    ):
        """Verify GCS paths work identically."""
        base_kwargs["source_path"] = "gcs://my-gcs-bucket/orders/"
        mock_hook = MockHook.return_value
        mock_hook.get_cursor.return_value = fake_cursor
        mock_hook.staging_table = fake_staging_table
        mock_hook.copy_into_staging.return_value = 5
        mock_hook.promote_append.return_value = 5

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[RowCountCheck(min=1)],
            **base_kwargs,
        )

        result = op.execute(context={})
        assert result["status"] == "success"
        assert result["source_path"] == "gcs://my-gcs-bucket/orders/"


class TestEndToEndFailure:
    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_fails_on_bad_data(self, MockHook, base_kwargs, fake_cursor_bad):
        mock_hook = MockHook.return_value
        mock_hook.get_cursor.return_value = fake_cursor_bad
        mock_hook.staging_table = "staging_orders_bad"
        mock_hook.copy_into_staging.return_value = 4

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[
                NullCheck(column="order_id", max_fraction=0.0),
                UniquenessCheck(columns=["order_id"]),
            ],
            on_failure="fail",
            **base_kwargs,
        )

        with pytest.raises(RuntimeError, match="Quality checks failed"):
            op.execute(context={})

        mock_hook.promote_append.assert_not_called()
        mock_hook.drop_staging_table.assert_called_once()

    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_warn_returns_report(self, MockHook, base_kwargs, fake_cursor_bad):
        mock_hook = MockHook.return_value
        mock_hook.get_cursor.return_value = fake_cursor_bad
        mock_hook.staging_table = "staging_orders_bad"
        mock_hook.copy_into_staging.return_value = 4

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[
                NullCheck(column="order_id", max_fraction=0.0),
            ],
            on_failure="warn",
            **base_kwargs,
        )

        result = op.execute(context={})
        assert result["status"] == "quality_check_failed"
        assert len(result["failed_checks"]) == 1


class TestEdgeCases:
    @patch(
        "airflow_s3_snowflake_quality.operators.snowflake_quality.SnowflakeStagingHook"
    )
    def test_no_checks_always_promotes(
        self, MockHook, base_kwargs, fake_cursor, fake_staging_table
    ):
        mock_hook = MockHook.return_value
        mock_hook.get_cursor.return_value = fake_cursor
        mock_hook.staging_table = fake_staging_table
        mock_hook.copy_into_staging.return_value = 5
        mock_hook.promote_append.return_value = 5

        op = SnowflakeDataQualityGateOperator(
            quality_checks=[],
            **base_kwargs,
        )
        result = op.execute(context={})
        assert result["status"] == "success"
        assert result["checks"] == []
