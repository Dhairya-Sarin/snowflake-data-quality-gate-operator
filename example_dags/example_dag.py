"""Example DAG demonstrating SnowflakeDataQualityGateOperator usage."""

from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator

from airflow_s3_snowflake_quality.checks import (
    AcceptedValuesCheck,
    CustomSQLCheck,
    FreshnessCheck,
    NullCheck,
    RowCountCheck,
    UniquenessCheck,
)
from airflow_s3_snowflake_quality.operators import SnowflakeDataQualityGateOperator

with DAG(
    dag_id="example_snowflake_quality_gate",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["example", "snowflake", "quality"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ── S3 source ────────────────────────────────────────────
    load_orders_s3 = SnowflakeDataQualityGateOperator(
        task_id="load_orders_from_s3",
        source_path="s3://my-data-lake/orders/dt={{ ds }}/",
        file_format="PARQUET",
        snowflake_conn_id="snowflake_prod",
        target_database="ANALYTICS",
        target_schema="PUBLIC",
        target_table="ORDERS",
        load_strategy="merge",
        merge_keys=["ORDER_ID"],
        storage_integration="s3_integration",
        quality_checks=[
            RowCountCheck(min=1000, max=500000),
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
        ],
        on_failure="fail",
    )

    # ── GCS source (same operator, different path) ───────────
    load_events_gcs = SnowflakeDataQualityGateOperator(
        task_id="load_events_from_gcs",
        source_path="gcs://my-gcs-bucket/events/dt={{ ds }}/",
        file_format="PARQUET",
        snowflake_conn_id="snowflake_prod",
        target_database="ANALYTICS",
        target_schema="PUBLIC",
        target_table="EVENTS",
        load_strategy="append",
        storage_integration="gcs_integration",
        quality_checks=[
            RowCountCheck(min=1),
            NullCheck(column="EVENT_ID", max_fraction=0.0),
        ],
    )

    end = EmptyOperator(task_id="end")

    start >> [load_orders_s3, load_events_gcs] >> end
