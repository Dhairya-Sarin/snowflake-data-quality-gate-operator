"""Apache Airflow provider metadata."""


def get_provider_info():
    return {
        "package-name": "airflow-provider-s3-snowflake-quality",
        "name": "S3 to Snowflake Quality",
        "description": "Load S3 data into Snowflake with built-in data quality checks.",
        "versions": ["0.1.0"],
    }
