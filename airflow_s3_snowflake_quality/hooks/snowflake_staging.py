"""Hook for managing Snowflake staging table lifecycle."""

from __future__ import annotations

import logging
import uuid
from typing import Any

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

log = logging.getLogger(__name__)


class SnowflakeStagingHook:
    """Manage a transient staging table in Snowflake.

    Creates a uniquely-named transient table, copies data from S3, and
    provides helpers for promotion (INSERT/MERGE) and cleanup.

    Parameters
    ----------
    snowflake_conn_id : str
        Airflow connection ID for Snowflake.
    target_database : str
        Database containing the target table.
    target_schema : str
        Schema containing the target table.
    target_table : str
        Final target table name.
    """

    def __init__(
        self,
        snowflake_conn_id: str,
        target_database: str,
        target_schema: str,
        target_table: str,
    ) -> None:
        self.snowflake_conn_id = snowflake_conn_id
        self.target_database = target_database
        self.target_schema = target_schema
        self.target_table = target_table
        self._hook: SnowflakeHook | None = None
        self._staging_table: str | None = None

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def hook(self) -> SnowflakeHook:
        if self._hook is None:
            self._hook = SnowflakeHook(snowflake_conn_id=self.snowflake_conn_id)
        return self._hook

    @property
    def fq_target(self) -> str:
        return f"{self.target_database}.{self.target_schema}.{self.target_table}"

    @property
    def staging_table(self) -> str:
        if self._staging_table is None:
            suffix = uuid.uuid4().hex[:8]
            self._staging_table = (
                f"{self.target_database}.{self.target_schema}"
                f".__stg_{self.target_table}_{suffix}"
            )
        return self._staging_table

    # ------------------------------------------------------------------
    # Staging lifecycle
    # ------------------------------------------------------------------

    def create_staging_table(self, cursor: Any) -> str:
        """Create a transient staging table cloned from the target schema."""
        log.info("Creating staging table %s", self.staging_table)
        cursor.execute(
            f"CREATE OR REPLACE TRANSIENT TABLE {self.staging_table} "
            f"LIKE {self.fq_target}"
        )
        return self.staging_table

    def copy_into_staging(
        self,
        cursor: Any,
        source_path: str,
        file_format: str,
        storage_integration: str | None = None,
        copy_options: str = "",
    ) -> int:
        """COPY INTO the staging table from a cloud storage path.

        Supports any path Snowflake understands: ``s3://``, ``gcs://``,
        ``azure://``. Returns the number of rows loaded.

        Notes
        -----
        For PARQUET loads into a structured table, Snowflake requires
        MATCH_BY_COLUMN_NAME (or an explicit transformation). Since the
        staging table is created LIKE the target table, we auto-inject
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE unless the caller has
        already supplied their own MATCH_BY_COLUMN_NAME option.
        """
        credentials = ""
        if storage_integration:
            credentials = f"STORAGE_INTEGRATION = {storage_integration}"

        normalized_file_format = file_format.upper().strip()
        normalized_copy_options = copy_options.strip()

        options: list[str] = []
        if normalized_copy_options:
            options.append(normalized_copy_options)

        if normalized_file_format == "PARQUET" and "MATCH_BY_COLUMN_NAME" not in normalized_copy_options.upper():
            options.append("MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE")

        copy_options_sql = " ".join(options)

        sql = (
            f"COPY INTO {self.staging_table} "
            f"FROM '{source_path}' "
            f"{credentials} "
            f"FILE_FORMAT = (TYPE = '{normalized_file_format}') "
            f"{copy_options_sql}"
        ).strip()

        log.info("Running COPY INTO staging: %s", sql)
        cursor.execute(sql)

        # Snowflake returns load metadata
        results = cursor.fetchall()
        total_rows = sum(int(r[3]) for r in results if len(r) > 3)
        log.info("Loaded %d rows into staging table.", total_rows)
        return total_rows

    # ------------------------------------------------------------------
    # Promotion strategies
    # ------------------------------------------------------------------

    def promote_append(self, cursor: Any) -> int:
        """INSERT INTO target SELECT * FROM staging."""
        sql = f"INSERT INTO {self.fq_target} SELECT * FROM {self.staging_table}"
        log.info("Promoting via APPEND")
        cursor.execute(sql)
        count = cursor.rowcount or 0
        log.info("Appended %d rows.", count)
        return count

    def promote_replace(self, cursor: Any) -> int:
        """Truncate target and INSERT from staging."""
        log.info("Promoting via REPLACE (truncate + insert)")
        cursor.execute(f"TRUNCATE TABLE IF EXISTS {self.fq_target}")
        return self.promote_append(cursor)

    def promote_merge(self, cursor: Any, merge_keys: list[str]) -> int:
        """MERGE INTO target USING staging ON merge keys.

        Updates all non-key columns and inserts new rows.
        """
        cursor.execute(f"DESCRIBE TABLE {self.staging_table}")
        all_cols = [row[0] for row in cursor.fetchall()]
        non_key_cols = [c for c in all_cols if c not in merge_keys]

        on_clause = " AND ".join(f"tgt.{k} = src.{k}" for k in merge_keys)
        update_clause = ", ".join(f"tgt.{c} = src.{c}" for c in non_key_cols)
        insert_cols = ", ".join(all_cols)
        insert_vals = ", ".join(f"src.{c}" for c in all_cols)

        sql = (
            f"MERGE INTO {self.fq_target} AS tgt "
            f"USING {self.staging_table} AS src "
            f"ON {on_clause} "
            f"WHEN MATCHED THEN UPDATE SET {update_clause} "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        )
        log.info("Promoting via MERGE")
        cursor.execute(sql)
        count = cursor.rowcount or 0
        log.info("Merged %d rows.", count)
        return count

    # ------------------------------------------------------------------
    # Cleanup
    # ------------------------------------------------------------------

    def drop_staging_table(self, cursor: Any) -> None:
        """Drop the staging table."""
        if self._staging_table:
            log.info("Dropping staging table %s", self._staging_table)
            cursor.execute(f"DROP TABLE IF EXISTS {self._staging_table}")

    def get_cursor(self) -> Any:
        """Return a Snowflake cursor."""
        return self.hook.get_conn().cursor()