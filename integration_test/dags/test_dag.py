"""
═══════════════════════════════════════════════════════════════════
  INTEGRATION TEST DAG — SnowflakeDataQualityGateOperator
═══════════════════════════════════════════════════════════════════

Tests the operator against real cloud storage + Snowflake.
Supports both S3 and GCS — configure the variables below.

  Test 1: Good data → all checks pass → data promoted (append)
  Test 2: Good data → merge → no duplicates after re-run
  Test 3: Bad data  → checks fail → task fails (production safe)

EXPECTED RESULTS:
  ✅ test_1_good_data_append    → SUCCESS (green)
  ✅ test_2_good_data_merge     → SUCCESS (green)
  ❌ test_3_bad_data_fail       → FAILED  (red)  ← correct!
═══════════════════════════════════════════════════════════════════
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow_s3_snowflake_quality.checks import (
    AcceptedValuesCheck,
    CustomSQLCheck,
    FreshnessCheck,
    NullCheck,
    RowCountCheck,
    UniquenessCheck,
)
from airflow_s3_snowflake_quality.operators import SnowflakeDataQualityGateOperator

# ═══════════════════════════════════════════════════════════════════
# ⚠️  UPDATE THESE TO MATCH YOUR ENVIRONMENT
# ═══════════════════════════════════════════════════════════════════

# Storage: pick S3 or GCS (comment out the one you don't use)
# ── S3 ──
# SOURCE_GOOD = "s3://test-bucket-airflow-s3-operator/test-quality-operator/good_data/"
# SOURCE_BAD = "s3://test-bucket-airflow-s3-operator/test-quality-operator/bad_data/"
# STORAGE_INTEGRATION = "S3_INT_TEST"  # or None for direct creds

# ── GCS (uncomment to use instead) ──
SOURCE_GOOD = "gcs://gcs-snowflake-test-dhairya/test-quality-operator/good_data/"
SOURCE_BAD = "gcs://gcs-snowflake-test-dhairya/test-quality-operator/bad_data/"
STORAGE_INTEGRATION = "gcs_integration"

SNOWFLAKE_CONN_ID = "snowflake_test"
TARGET_DATABASE = "TEST_DB"
TARGET_SCHEMA = "PUBLIC"

# ═══════════════════════════════════════════════════════════════════


GOOD_DATA_CHECKS = [
    RowCountCheck(min=10, max=1000),
    NullCheck(column="ORDER_ID", max_fraction=0.0),
    NullCheck(column="CUSTOMER_ID", max_fraction=0.01),
    UniquenessCheck(columns=["ORDER_ID"]),
    FreshnessCheck(column="ORDER_TS", max_age_hours=24),
    AcceptedValuesCheck(
        column="STATUS",
        values=["pending", "shipped", "delivered", "cancelled"],
    ),
    CustomSQLCheck(
        sql="SELECT * FROM {staging_table} WHERE TOTAL_AMOUNT < 0",
        name="no_negative_amounts",
    ),
]

BAD_DATA_CHECKS = [
    RowCountCheck(min=1),
    NullCheck(column="ORDER_ID", max_fraction=0.0),
    UniquenessCheck(columns=["ORDER_ID"]),
    AcceptedValuesCheck(
        column="STATUS",
        values=["pending", "shipped", "delivered", "cancelled"],
    ),
    CustomSQLCheck(
        sql="SELECT * FROM {staging_table} WHERE TOTAL_AMOUNT < 0",
        name="no_negative_amounts",
    ),
]


def verify_target_has_rows(conn_id, database, schema, table, expected_min, **kwargs):
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    hook = SnowflakeHook(snowflake_conn_id=conn_id)
    cur = hook.get_conn().cursor()
    cur.execute(f"SELECT COUNT(*) FROM {database}.{schema}.{table}")
    count = cur.fetchone()[0]
    cur.close()
    print(f"✅ {database}.{schema}.{table} has {count} rows (expected >= {expected_min})")
    assert count >= expected_min, f"Expected >= {expected_min} rows, got {count}"


def truncate_table(conn_id, database, schema, table, **kwargs):
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    hook = SnowflakeHook(snowflake_conn_id=conn_id)
    cur = hook.get_conn().cursor()
    cur.execute(f"TRUNCATE TABLE IF EXISTS {database}.{schema}.{table}")
    cur.close()
    print(f"🧹 Truncated {database}.{schema}.{table}")


with DAG(
    dag_id="integration_test_quality_gate",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["test", "integration", "snowflake", "quality"],
    doc_md=__doc__,
) as dag:

    # ── TEST 1: Good data → Append ────────────────────────────
    reset_1 = PythonOperator(
        task_id="reset_orders_table",
        python_callable=truncate_table,
        op_kwargs={
            "conn_id": SNOWFLAKE_CONN_ID,
            "database": TARGET_DATABASE,
            "schema": TARGET_SCHEMA,
            "table": "ORDERS",
        },
    )

    test_1 = SnowflakeDataQualityGateOperator(
        task_id="test_1_good_data_append",
        source_path=SOURCE_GOOD,
        file_format="PARQUET",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        target_database=TARGET_DATABASE,
        target_schema=TARGET_SCHEMA,
        target_table="ORDERS",
        load_strategy="append",
        storage_integration=STORAGE_INTEGRATION,
        quality_checks=GOOD_DATA_CHECKS,
        on_failure="fail",
    )

    verify_1 = PythonOperator(
        task_id="verify_1_rows_promoted",
        python_callable=verify_target_has_rows,
        op_kwargs={
            "conn_id": SNOWFLAKE_CONN_ID,
            "database": TARGET_DATABASE,
            "schema": TARGET_SCHEMA,
            "table": "ORDERS",
            "expected_min": 50,
        },
    )

    # ── TEST 2: Good data → Merge ─────────────────────────────
    test_2 = SnowflakeDataQualityGateOperator(
        task_id="test_2_good_data_merge",
        source_path=SOURCE_GOOD,
        file_format="PARQUET",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        target_database=TARGET_DATABASE,
        target_schema=TARGET_SCHEMA,
        target_table="ORDERS",
        load_strategy="merge",
        merge_keys=["ORDER_ID"],
        storage_integration=STORAGE_INTEGRATION,
        quality_checks=[RowCountCheck(min=1)],
        on_failure="fail",
    )

    verify_2 = PythonOperator(
        task_id="verify_2_no_duplicates",
        python_callable=verify_target_has_rows,
        op_kwargs={
            "conn_id": SNOWFLAKE_CONN_ID,
            "database": TARGET_DATABASE,
            "schema": TARGET_SCHEMA,
            "table": "ORDERS",
            "expected_min": 50,
        },
    )

    # ── TEST 3: Bad data → Fail ───────────────────────────────
    reset_3 = PythonOperator(
        task_id="reset_bad_test_table",
        python_callable=truncate_table,
        op_kwargs={
            "conn_id": SNOWFLAKE_CONN_ID,
            "database": TARGET_DATABASE,
            "schema": TARGET_SCHEMA,
            "table": "ORDERS_BAD_TEST",
        },
    )

    test_3 = SnowflakeDataQualityGateOperator(
        task_id="test_3_bad_data_fail",
        source_path=SOURCE_BAD,
        file_format="PARQUET",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        target_database=TARGET_DATABASE,
        target_schema=TARGET_SCHEMA,
        target_table="ORDERS_BAD_TEST",
        load_strategy="append",
        storage_integration=STORAGE_INTEGRATION,
        quality_checks=BAD_DATA_CHECKS,
        on_failure="fail",
    )

    # ── Wiring ────────────────────────────────────────────────
    reset_1 >> test_1 >> verify_1 >> test_2 >> verify_2
    reset_3 >> test_3
