"""
Common Utilities for ETL Jobs

This module provides shared utility functions that can be used across all ETL jobs
in the Bronze, Silver, and Gold layers.
"""

import sys
from datetime import datetime
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit
from pathlib import Path

# Import config
from config import SparkConfig, PostgresConfig, JobSettings


def create_spark_session(app_name: str, include_jdbc: bool = False) -> SparkSession:
    """
    Create and configure a Spark session with centralized configuration.

    Args:
        app_name: Name of the Spark application
        include_jdbc: Whether to include JDBC driver configuration (for Gold layer jobs)

    Returns:
        Configured SparkSession

    Raises:
        FileNotFoundError: If JDBC driver is required but not found
    """
    spark_builder = SparkSession.builder \
        .appName(app_name) \
        .master(SparkConfig.MASTER)

    # Apply appropriate config based on job type
    if include_jdbc:
        # Validate JDBC jar exists before configuring Spark
        jar_path = SparkConfig.POSTGRES_JDBC_JAR
        if not jar_path.exists():
            raise FileNotFoundError(
                f"PostgreSQL JDBC driver not found at: {jar_path}\n"
                f"Please download from: https://jdbc.postgresql.org/download/\n"
                f"Or set POSTGRES_JDBC_JAR in .env file"
            )
        config_dict = SparkConfig.get_jdbc_config()
    else:
        config_dict = SparkConfig.get_common_config()

    for key, value in config_dict.items():
        spark_builder = spark_builder.config(key, value)

    return spark_builder.getOrCreate()


def df_is_empty(df: DataFrame) -> bool:
    """
    Check if a DataFrame is empty in a Python 3.13-compatible way.

    Avoids df.rdd.isEmpty() which can cause Python worker crashes with Python 3.13.
    Prefers DataFrame.isEmpty() (Spark 3.3+) or falls back to limit(1).count() == 0.

    Args:
        df: The DataFrame to check

    Returns:
        True if the DataFrame is empty, False otherwise
    """
    try:
        # Spark 3.3+ has built-in isEmpty()
        return df.isEmpty()
    except AttributeError:
        # Fallback for older Spark versions
        # Using limit(1).count() is more efficient than full count()
        return df.limit(1).count() == 0


def augment_dataframe(df: DataFrame, source_system: str = None, run_id: str = None) -> DataFrame:
    """
    Add metadata columns to a DataFrame.

    Adds the following columns:
    - processing_timestamp: UTC timestamp when data was processed
    - processing_date: Local datetime string when data was processed
    - source_system: Identifier for the source system
    - run_id: Unique identifier for this ETL run

    Args:
        df: Input DataFrame
        source_system: Source system identifier (defaults to JobSettings.SOURCE_SYSTEM)
        run_id: Run identifier (defaults to JobSettings.DEFAULT_RUN_ID)

    Returns:
        DataFrame with metadata columns added
    """
    if source_system is None:
        source_system = JobSettings.SOURCE_SYSTEM

    if run_id is None:
        run_id = JobSettings.DEFAULT_RUN_ID

    current_time = datetime.utcnow()
    processing_date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    return df.withColumn("processing_timestamp", lit(current_time)) \
             .withColumn("processing_date", lit(processing_date_str)) \
             .withColumn("source_system", lit(source_system)) \
             .withColumn("run_id", lit(run_id))


def write_parquet(df: DataFrame, output_path: Path, mode: str = "overwrite", partition_cols: list = None):
    """
    Write DataFrame to Parquet format with standard settings.

    Args:
        df: DataFrame to write
        output_path: Output directory path
        mode: Write mode (default: "overwrite")
        partition_cols: List of columns to partition by (optional)
    """
    writer = df.write.mode(mode).format("parquet")

    if partition_cols:
        writer = writer.partitionBy(*partition_cols)

    writer.save(str(output_path))


def get_postgres_jdbc_properties() -> dict:
    """
    Get PostgreSQL JDBC connection properties from centralized config.

    Returns:
        Dictionary with JDBC connection properties
    """
    return PostgresConfig.get_connection_properties()


def get_postgres_jdbc_url() -> str:
    """
    Get PostgreSQL JDBC URL from centralized config.

    Returns:
        JDBC connection URL string
    """
    return PostgresConfig.get_jdbc_url()


def read_parquet(spark: SparkSession, input_path: Path) -> DataFrame:
    """
    Read Parquet file(s) from the specified path.

    Args:
        spark: SparkSession instance
        input_path: Path to Parquet file(s)

    Returns:
        DataFrame loaded from Parquet
    """
    return spark.read.parquet(str(input_path))


__all__ = [
    'create_spark_session',
    'augment_dataframe',
    'write_parquet',
    'read_parquet',
    'get_postgres_jdbc_properties',
    'get_postgres_jdbc_url',
]
