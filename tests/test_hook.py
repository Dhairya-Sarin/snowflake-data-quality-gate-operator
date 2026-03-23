"""Tests for SnowflakeStagingHook — verifies SQL generation and lifecycle."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from airflow_s3_snowflake_quality.hooks.snowflake_staging import SnowflakeStagingHook


@pytest.fixture()
def hook():
    return SnowflakeStagingHook(
        snowflake_conn_id="snow_test",
        target_database="DB",
        target_schema="SCH",
        target_table="ORDERS",
    )


class TestProperties:
    def test_fq_target(self, hook):
        assert hook.fq_target == "DB.SCH.ORDERS"

    def test_staging_table_format(self, hook):
        st = hook.staging_table
        assert st.startswith("DB.SCH.__stg_ORDERS_")
        assert len(st.split("_")[-1]) == 8  # uuid hex suffix

    def test_staging_table_is_stable(self, hook):
        """Accessing the property multiple times returns the same name."""
        assert hook.staging_table == hook.staging_table


class TestCreateStagingTable:
    def test_creates_transient_table(self, hook):
        cursor = MagicMock()
        result = hook.create_staging_table(cursor)
        sql = cursor.execute.call_args[0][0]
        assert "CREATE OR REPLACE TRANSIENT TABLE" in sql
        assert hook.fq_target in sql
        assert result == hook.staging_table


class TestCopyIntoStaging:
    def test_basic_copy(self, hook):
        cursor = MagicMock()
        # Simulate Snowflake COPY result: (file, status, rows_parsed, rows_loaded, ...)
        cursor.fetchall.return_value = [
            ("file1.parquet", "LOADED", 500, 500, 0, 0, None, None, None),
            ("file2.parquet", "LOADED", 300, 300, 0, 0, None, None, None),
        ]
        # Force staging_table to be set
        _ = hook.staging_table

        rows = hook.copy_into_staging(cursor, "s3://bucket/prefix/", "PARQUET")
        sql = cursor.execute.call_args[0][0]

        assert rows == 800
        assert "COPY INTO" in sql
        assert "s3://bucket/prefix/" in sql
        assert "PARQUET" in sql

    def test_with_storage_integration(self, hook):
        cursor = MagicMock()
        cursor.fetchall.return_value = [("f.parquet", "LOADED", 10, 10, 0, 0, None, None, None)]
        _ = hook.staging_table

        hook.copy_into_staging(
            cursor, "s3://b/p/", "PARQUET", storage_integration="MY_INT"
        )
        sql = cursor.execute.call_args[0][0]
        assert "STORAGE_INTEGRATION = MY_INT" in sql


class TestPromote:
    def test_promote_append(self, hook):
        cursor = MagicMock()
        cursor.rowcount = 100
        _ = hook.staging_table

        count = hook.promote_append(cursor)
        sql = cursor.execute.call_args[0][0]
        assert count == 100
        assert "INSERT INTO DB.SCH.ORDERS" in sql
        assert hook.staging_table in sql

    def test_promote_replace_truncates_first(self, hook):
        cursor = MagicMock()
        cursor.rowcount = 50
        _ = hook.staging_table

        hook.promote_replace(cursor)
        calls = [c[0][0] for c in cursor.execute.call_args_list]
        assert any("TRUNCATE" in c for c in calls)
        assert any("INSERT INTO" in c for c in calls)

    def test_promote_merge_builds_correct_sql(self, hook):
        cursor = MagicMock()
        # DESCRIBE TABLE returns column metadata
        cursor.fetchall.return_value = [
            ("ORDER_ID",), ("CUSTOMER_ID",), ("AMOUNT",),
        ]
        cursor.rowcount = 30
        _ = hook.staging_table

        count = hook.promote_merge(cursor, merge_keys=["ORDER_ID"])
        merge_sql = cursor.execute.call_args[0][0]

        assert count == 30
        assert "MERGE INTO DB.SCH.ORDERS" in merge_sql
        assert "tgt.ORDER_ID = src.ORDER_ID" in merge_sql
        assert "tgt.CUSTOMER_ID = src.CUSTOMER_ID" in merge_sql
        assert "tgt.AMOUNT = src.AMOUNT" in merge_sql
        assert "WHEN NOT MATCHED THEN INSERT" in merge_sql


class TestCleanup:
    def test_drop_staging_table(self, hook):
        cursor = MagicMock()
        _ = hook.staging_table  # trigger creation of name
        hook.drop_staging_table(cursor)
        sql = cursor.execute.call_args[0][0]
        assert "DROP TABLE IF EXISTS" in sql

    def test_drop_noop_if_never_created(self, hook):
        """If staging table was never accessed, drop is a no-op."""
        cursor = MagicMock()
        hook.drop_staging_table(cursor)
        cursor.execute.assert_not_called()
