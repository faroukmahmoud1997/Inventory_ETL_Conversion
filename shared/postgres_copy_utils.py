"""
PostgreSQL COPY Utilities for V2 ETL Pipeline

This module provides functions for loading large datasets to PostgreSQL
using CSV export + COPY command, which is 10-100x faster than JDBC.

Key Features:
- CSV export from Spark DataFrames
- PostgreSQL COPY FROM for bulk loading
- Retention policy management
- Resume capability with manifest tracking
"""

import os
import glob
import logging
import shutil
from pathlib import Path
from typing import List, Optional, Tuple
from datetime import datetime

import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_batch

from pyspark.sql import DataFrame, SparkSession

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))

from config import PostgresConfig, PostgresLoadConfig, CSV_STAGING_DIR, ensure_directory

logger = logging.getLogger(__name__)


def ensure_schema_exists(schema_name: str = None) -> bool:
    """
    Ensure the PostgreSQL schema exists, creating it if necessary.

    Args:
        schema_name: Schema name (default: from config)

    Returns:
        True if schema was created, False if it already existed
    """
    if schema_name is None:
        schema_name = PostgresConfig.SCHEMA

    conn = psycopg2.connect(
        host=PostgresConfig.HOST,
        port=PostgresConfig.PORT,
        database=PostgresConfig.DATABASE,
        user=PostgresConfig.USER,
        password=PostgresConfig.PASSWORD
    )

    try:
        cursor = conn.cursor()

        # Check if schema exists
        cursor.execute("""
            SELECT EXISTS (
                SELECT FROM information_schema.schemata
                WHERE schema_name = %s
            )
        """, (schema_name,))

        if cursor.fetchone()[0]:
            logger.debug(f"Schema {schema_name} already exists")
            return False

        # Create schema
        cursor.execute(sql.SQL("CREATE SCHEMA {}").format(
            sql.Identifier(schema_name)
        ))
        conn.commit()

        logger.info(f"Created schema {schema_name}")
        return True

    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to create schema {schema_name}: {e}")
        raise
    finally:
        conn.close()


def export_to_csv(
    df: DataFrame,
    output_path: Path,
    partition_count: int = None,
    include_header: bool = True
) -> List[Path]:
    """
    Export DataFrame to CSV files for PostgreSQL COPY.

    Args:
        df: DataFrame to export
        output_path: Directory path for CSV files
        partition_count: Number of CSV partitions (default: from config)
        include_header: Whether to include header row

    Returns:
        List of paths to generated CSV files
    """
    output_path = Path(output_path)
    ensure_directory(output_path)

    if partition_count is None:
        partition_count = PostgresLoadConfig.CSV_PARTITION_COUNT

    logger.info(f"Exporting DataFrame to {partition_count} CSV files at {output_path}")

    # Coalesce to target partition count and write
    df.coalesce(partition_count) \
        .write \
        .mode("overwrite") \
        .option("header", str(include_header).lower()) \
        .option("quote", '"') \
        .option("escape", '"') \
        .csv(str(output_path))

    # Find all generated CSV files
    csv_files = list(output_path.glob("*.csv"))
    logger.info(f"Generated {len(csv_files)} CSV files")

    return csv_files


def load_csv_with_copy(
    csv_path: Path,
    table_name: str,
    schema_name: str = None,
    truncate_first: bool = False
) -> int:
    """
    Load CSV file to PostgreSQL using COPY command.

    Args:
        csv_path: Path to CSV file
        table_name: Target table name
        schema_name: Target schema (default: from config)
        truncate_first: Whether to truncate table before loading

    Returns:
        Number of rows loaded
    """
    if schema_name is None:
        schema_name = PostgresConfig.SCHEMA

    full_table = f"{schema_name}.{table_name}"

    conn = psycopg2.connect(
        host=PostgresConfig.HOST,
        port=PostgresConfig.PORT,
        database=PostgresConfig.DATABASE,
        user=PostgresConfig.USER,
        password=PostgresConfig.PASSWORD
    )

    try:
        cursor = conn.cursor()

        if truncate_first:
            cursor.execute(sql.SQL("TRUNCATE TABLE {}").format(
                sql.Identifier(schema_name, table_name)
            ))
            logger.info(f"Truncated table {full_table}")

        # Load CSV using COPY
        with open(csv_path, 'r', encoding='utf-8') as f:
            # Skip header row
            next(f)
            cursor.copy_expert(
                sql.SQL("COPY {} FROM STDIN WITH (FORMAT CSV, HEADER FALSE, QUOTE '\"', ESCAPE '\"')").format(
                    sql.Identifier(schema_name, table_name)
                ),
                f
            )

        # Get row count
        cursor.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(
            sql.Identifier(schema_name, table_name)
        ))
        row_count = cursor.fetchone()[0]

        conn.commit()
        logger.info(f"Loaded {csv_path.name} to {full_table}")

        return row_count

    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to load {csv_path}: {e}")
        raise
    finally:
        conn.close()


def load_csv_directory_with_copy(
    csv_dir: Path,
    table_name: str,
    schema_name: str = None,
    truncate_first: bool = True
) -> int:
    """
    Load all CSV files from a directory to PostgreSQL.

    Args:
        csv_dir: Directory containing CSV files
        table_name: Target table name
        schema_name: Target schema (default: from config)
        truncate_first: Whether to truncate table before loading

    Returns:
        Total number of rows loaded
    """
    csv_files = sorted(Path(csv_dir).glob("*.csv"))

    if not csv_files:
        logger.warning(f"No CSV files found in {csv_dir}")
        return 0

    logger.info(f"Loading {len(csv_files)} CSV files to {table_name}")

    if schema_name is None:
        schema_name = PostgresConfig.SCHEMA

    conn = psycopg2.connect(
        host=PostgresConfig.HOST,
        port=PostgresConfig.PORT,
        database=PostgresConfig.DATABASE,
        user=PostgresConfig.USER,
        password=PostgresConfig.PASSWORD
    )

    total_rows = 0

    try:
        cursor = conn.cursor()

        if truncate_first:
            cursor.execute(sql.SQL("TRUNCATE TABLE {}").format(
                sql.Identifier(schema_name, table_name)
            ))
            conn.commit()
            logger.info(f"Truncated table {schema_name}.{table_name}")

        for i, csv_path in enumerate(csv_files):
            with open(csv_path, 'r', encoding='utf-8') as f:
                # Skip header row
                next(f)
                cursor.copy_expert(
                    sql.SQL("COPY {} FROM STDIN WITH (FORMAT CSV, HEADER FALSE, QUOTE '\"', ESCAPE '\"')").format(
                        sql.Identifier(schema_name, table_name)
                    ),
                    f
                )
            conn.commit()

            if (i + 1) % 5 == 0:
                logger.info(f"Loaded {i + 1}/{len(csv_files)} files")

        # Get final row count
        cursor.execute(sql.SQL("SELECT COUNT(*) FROM {}").format(
            sql.Identifier(schema_name, table_name)
        ))
        total_rows = cursor.fetchone()[0]

        logger.info(f"Completed loading {len(csv_files)} files. Total rows: {total_rows:,}")

    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to load CSV files: {e}")
        raise
    finally:
        conn.close()

    return total_rows


def load_large_dataset(
    df: DataFrame,
    table_name: str,
    schema_name: str = None,
    use_jdbc_for_small: bool = True
) -> int:
    """
    Load DataFrame to PostgreSQL using optimal strategy based on size.

    For small datasets (< threshold): Uses JDBC
    For large datasets (>= threshold): Uses CSV + COPY

    Args:
        df: DataFrame to load
        table_name: Target table name
        schema_name: Target schema (default: from config)
        use_jdbc_for_small: Use JDBC for datasets below threshold

    Returns:
        Number of rows loaded
    """
    if schema_name is None:
        schema_name = PostgresConfig.SCHEMA

    # Ensure schema exists before attempting to load
    ensure_schema_exists(schema_name)

    # Count rows to determine strategy
    row_count = df.count()
    threshold = PostgresLoadConfig.CSV_COPY_THRESHOLD_ROWS

    logger.info(f"Loading {row_count:,} rows to {schema_name}.{table_name}")

    if use_jdbc_for_small and row_count < threshold:
        # Use JDBC for small datasets
        logger.info(f"Using JDBC (row count {row_count:,} < threshold {threshold:,})")
        return _load_with_jdbc(df, table_name, schema_name)
    else:
        # Use CSV + COPY for large datasets
        logger.info(f"Using CSV + COPY (row count {row_count:,} >= threshold {threshold:,})")
        return _load_with_csv_copy(df, table_name, schema_name)


def _load_with_jdbc(
    df: DataFrame,
    table_name: str,
    schema_name: str
) -> int:
    """Load DataFrame using JDBC."""
    jdbc_url = PostgresConfig.get_jdbc_url()
    properties = PostgresConfig.get_connection_properties()

    # Quote identifiers to handle special characters like hyphens
    full_table = f'"{schema_name}"."{table_name}"'

    df.write \
        .mode("overwrite") \
        .jdbc(jdbc_url, full_table, properties=properties)

    return df.count()


def _ensure_table_exists(
    df: DataFrame,
    table_name: str,
    schema_name: str
) -> None:
    """
    Ensure table exists by creating it with JDBC if needed.

    Uses a small sample write to create the table structure.
    """
    conn = psycopg2.connect(
        host=PostgresConfig.HOST,
        port=PostgresConfig.PORT,
        database=PostgresConfig.DATABASE,
        user=PostgresConfig.USER,
        password=PostgresConfig.PASSWORD
    )

    try:
        cursor = conn.cursor()

        # Check if table exists
        cursor.execute("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
            )
        """, (schema_name, table_name))

        if cursor.fetchone()[0]:
            logger.debug(f"Table {schema_name}.{table_name} already exists")
            return

        logger.info(f"Table {schema_name}.{table_name} does not exist, creating...")

    finally:
        conn.close()

    # Create table using JDBC with empty DataFrame (just schema)
    jdbc_url = PostgresConfig.get_jdbc_url()
    properties = PostgresConfig.get_connection_properties()

    # Quote identifiers to handle special characters like hyphens
    full_table = f'"{schema_name}"."{table_name}"'

    # Write empty DataFrame to create table structure
    empty_df = df.limit(0)
    empty_df.write \
        .mode("overwrite") \
        .jdbc(jdbc_url, full_table, properties=properties)

    logger.info(f"Created table {schema_name}.{table_name}")


def _load_with_csv_copy(
    df: DataFrame,
    table_name: str,
    schema_name: str
) -> int:
    """Load DataFrame using CSV export + PostgreSQL COPY."""
    # Ensure table exists before COPY
    _ensure_table_exists(df, table_name, schema_name)

    # Create staging directory
    csv_staging = ensure_directory(CSV_STAGING_DIR / table_name)

    try:
        # Export to CSV
        export_to_csv(df, csv_staging)

        # Load with COPY
        row_count = load_csv_directory_with_copy(
            csv_staging,
            table_name,
            schema_name,
            truncate_first=True
        )

        return row_count

    finally:
        # Cleanup staging directory
        if csv_staging.exists():
            shutil.rmtree(csv_staging)
            logger.info(f"Cleaned up staging directory: {csv_staging}")


def apply_retention_policy(
    table_name: str,
    schema_name: str = None,
    retention_weeks: int = None,
    date_col: str = None,
    year_col: str = "year",
    week_col: str = "week_number"
) -> int:
    """
    Apply retention policy to weekly trend data.

    Deletes data older than the retention window.

    Args:
        table_name: Target table name
        schema_name: Target schema (default: from config)
        retention_weeks: Number of weeks to retain (default: from config)
        date_col: Name of DATE column (if provided, uses simple date comparison)
        year_col: Name of year column (used only if date_col is None)
        week_col: Name of week number column (used only if date_col is None)

    Returns:
        Number of rows deleted
    """
    if schema_name is None:
        schema_name = PostgresConfig.SCHEMA

    if retention_weeks is None:
        retention_weeks = PostgresLoadConfig.WEEKLY_RETENTION_WEEKS

    conn = psycopg2.connect(
        host=PostgresConfig.HOST,
        port=PostgresConfig.PORT,
        database=PostgresConfig.DATABASE,
        user=PostgresConfig.USER,
        password=PostgresConfig.PASSWORD
    )

    try:
        cursor = conn.cursor()

        # Calculate cutoff date
        cutoff_date = datetime.now() - timedelta(weeks=retention_weeks)

        if date_col:
            # Use simple date comparison for DATE column
            delete_query = sql.SQL("""
                DELETE FROM {table}
                WHERE {date_col} < %s
            """).format(
                table=sql.Identifier(schema_name, table_name),
                date_col=sql.Identifier(date_col)
            )
            cursor.execute(delete_query, (cutoff_date.date(),))
        else:
            # Use year/week comparison for separate columns
            cutoff_year = cutoff_date.isocalendar()[0]
            cutoff_week = cutoff_date.isocalendar()[1]

            delete_query = sql.SQL("""
                DELETE FROM {table}
                WHERE ({year_col} < %s)
                   OR ({year_col} = %s AND {week_col} < %s)
            """).format(
                table=sql.Identifier(schema_name, table_name),
                year_col=sql.Identifier(year_col),
                week_col=sql.Identifier(week_col)
            )
            cursor.execute(delete_query, (cutoff_year, cutoff_year, cutoff_week))
        deleted_count = cursor.rowcount

        conn.commit()

        if deleted_count > 0:
            logger.info(f"Retention policy: Deleted {deleted_count:,} rows older than {retention_weeks} weeks")
        else:
            logger.info(f"Retention policy: No rows older than {retention_weeks} weeks found")

        return deleted_count

    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to apply retention policy: {e}")
        raise
    finally:
        conn.close()


def create_table_if_not_exists(
    table_name: str,
    columns: List[Tuple[str, str]],
    schema_name: str = None,
    primary_key: List[str] = None
) -> bool:
    """
    Create table if it doesn't exist.

    Args:
        table_name: Table name
        columns: List of (column_name, column_type) tuples
        schema_name: Schema name (default: from config)
        primary_key: List of primary key column names

    Returns:
        True if table was created, False if it already existed
    """
    if schema_name is None:
        schema_name = PostgresConfig.SCHEMA

    conn = psycopg2.connect(
        host=PostgresConfig.HOST,
        port=PostgresConfig.PORT,
        database=PostgresConfig.DATABASE,
        user=PostgresConfig.USER,
        password=PostgresConfig.PASSWORD
    )

    try:
        cursor = conn.cursor()

        # Check if table exists
        cursor.execute("""
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
            )
        """, (schema_name, table_name))

        if cursor.fetchone()[0]:
            logger.info(f"Table {schema_name}.{table_name} already exists")
            return False

        # Build column definitions
        col_defs = ", ".join([f"{name} {dtype}" for name, dtype in columns])

        if primary_key:
            pk_def = f", PRIMARY KEY ({', '.join(primary_key)})"
        else:
            pk_def = ""

        # Create table
        create_sql = f"CREATE TABLE {schema_name}.{table_name} ({col_defs}{pk_def})"
        cursor.execute(create_sql)
        conn.commit()

        logger.info(f"Created table {schema_name}.{table_name}")
        return True

    except Exception as e:
        conn.rollback()
        logger.error(f"Failed to create table: {e}")
        raise
    finally:
        conn.close()


# Import timedelta for retention policy
from datetime import timedelta
