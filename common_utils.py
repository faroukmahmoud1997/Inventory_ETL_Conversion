"""
Common Utilities for ETL Jobs

This module provides shared utility functions that can be used across all ETL jobs
in the Bronze, Silver, and Gold layers.
"""

import sys
import logging
from datetime import datetime, timezone
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import lit, spark_partition_id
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

    # Use timezone-aware datetime (fixes deprecation warning)
    current_time = datetime.now(timezone.utc).replace(tzinfo=None)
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


class ProgressTracker:
    """
    Track and log progress for large dataset processing.

    Logs progress at specified intervals (e.g., every 10,000 rows processed).
    """

    def __init__(self, logger: logging.Logger, log_interval: int = 10000, operation: str = "Processing"):
        """
        Initialize progress tracker.

        Args:
            logger: Logger instance to use for progress messages
            log_interval: Number of rows between progress logs (default: 10000)
            operation: Description of the operation being tracked (default: "Processing")
        """
        self.logger = logger
        self.log_interval = log_interval
        self.operation = operation
        self.start_time = datetime.now()

    def log_dataframe_count(self, df: DataFrame, description: str = "Total rows"):
        """
        Log the count of a DataFrame with timing information.

        Args:
            df: DataFrame to count
            description: Description of what's being counted
        """
        count = df.count()
        elapsed = (datetime.now() - self.start_time).total_seconds()
        self.logger.info(f"[PROGRESS] {description}: {count:,} rows (elapsed: {elapsed:.1f}s)")
        return count

    def add_progress_id(self, df: DataFrame) -> DataFrame:
        """
        Add a monotonically increasing ID column for progress tracking.

        Args:
            df: Input DataFrame

        Returns:
            DataFrame with progress_id column added
        """
        from pyspark.sql.functions import monotonically_increasing_id
        return df.withColumn("progress_id", monotonically_increasing_id())

    def process_with_progress(self, df: DataFrame, process_func, description: str = None):
        """
        Process a DataFrame with progress logging.

        This method caches the DataFrame, counts it, applies the processing function,
        and logs progress.

        Args:
            df: Input DataFrame
            process_func: Function that takes a DataFrame and returns a processed DataFrame
            description: Description of the processing step

        Returns:
            Processed DataFrame
        """
        desc = description or self.operation

        # Cache and count input
        df.cache()
        input_count = self.log_dataframe_count(df, f"{desc} - Input")

        # Apply processing
        self.logger.info(f"[PROGRESS] Starting: {desc}")
        result = process_func(df)

        # Count output
        output_count = self.log_dataframe_count(result, f"{desc} - Output")

        # Log statistics
        elapsed = (datetime.now() - self.start_time).total_seconds()
        if elapsed > 0:
            rate = output_count / elapsed
            self.logger.info(f"[PROGRESS] {desc} complete: {output_count:,} rows ({rate:.0f} rows/sec)")

        df.unpersist()
        return result


def log_dataframe_stats(df: DataFrame, logger: logging.Logger, label: str = "DataFrame"):
    """
    Log statistics about a DataFrame without triggering full computation.

    Args:
        df: DataFrame to analyze
        logger: Logger instance
        label: Label for this DataFrame in logs
    """
    try:
        # Get schema info
        num_columns = len(df.columns)
        logger.info(f"[STATS] {label}: {num_columns} columns")

        # Try to get partition count (doesn't trigger computation)
        num_partitions = df.rdd.getNumPartitions()
        logger.info(f"[STATS] {label}: {num_partitions} partitions")

    except Exception as e:
        logger.warning(f"[STATS] Could not get stats for {label}: {e}")


def repartition_for_large_dataset(df: DataFrame, target_partition_size_mb: int = 128) -> DataFrame:
    """
    Repartition DataFrame for efficient processing of large datasets.

    Estimates appropriate number of partitions based on data size and available cores.

    Args:
        df: Input DataFrame
        target_partition_size_mb: Target size per partition in MB (default: 128)

    Returns:
        Repartitioned DataFrame
    """
    import os

    # Get number of available cores
    num_cores = os.cpu_count() or 4

    # Estimate data size (rough heuristic)
    num_partitions = df.rdd.getNumPartitions()

    # For large datasets, aim for 2-3x cores to allow for good parallelism
    # but not so many that overhead becomes a problem
    target_partitions = max(num_cores * 2, min(num_partitions, num_cores * 4))

    if num_partitions != target_partitions:
        return df.repartition(target_partitions)

    return df


__all__ = [
    'create_spark_session',
    'augment_dataframe',
    'write_parquet',
    'read_parquet',
    'get_postgres_jdbc_properties',
    'get_postgres_jdbc_url',
    'df_is_empty',
    'ProgressTracker',
    'log_dataframe_stats',
    'repartition_for_large_dataset',
]
