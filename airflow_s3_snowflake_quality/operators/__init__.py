"""Operators for Snowflake data quality gate provider."""

from airflow_s3_snowflake_quality.operators.snowflake_quality import (
    SnowflakeDataQualityGateOperator,
)

__all__ = ["SnowflakeDataQualityGateOperator"]
