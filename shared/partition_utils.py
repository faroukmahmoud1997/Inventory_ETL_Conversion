"""
Partition Utilities for V2 ETL Pipeline

This module provides functions for managing Parquet partitions, replacing
Apache Iceberg's dynamic partition overwrite functionality.

Key Features:
- Extract affected partitions from DataFrame
- Delete existing partition directories before writing
- Write with partition-aware overwrite semantics
"""

import os
import shutil
import logging
from pathlib import Path
from typing import List, Tuple, Optional, Set

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

logger = logging.getLogger(__name__)


def get_affected_partitions(
    df: DataFrame,
    partition_cols: List[str]
) -> List[Tuple]:
    """
    Get distinct partition values from a DataFrame.

    Args:
        df: Input DataFrame
        partition_cols: List of partition column names

    Returns:
        List of tuples, each containing partition values
    """
    partition_values = df.select(partition_cols).distinct().collect()
    return [tuple(row[col] for col in partition_cols) for row in partition_values]


def build_partition_path(
    base_path: Path,
    partition_cols: List[str],
    partition_values: Tuple
) -> Path:
    """
    Build the directory path for a specific partition.

    Args:
        base_path: Base output directory
        partition_cols: List of partition column names
        partition_values: Tuple of partition values

    Returns:
        Path to the partition directory
    """
    parts = []
    for col_name, col_value in zip(partition_cols, partition_values):
        parts.append(f"{col_name}={col_value}")
    return base_path / "/".join(parts)


def delete_partition_directories(
    base_path: Path,
    partition_cols: List[str],
    affected_partitions: List[Tuple]
) -> int:
    """
    Delete existing partition directories.

    Args:
        base_path: Base output directory
        partition_cols: List of partition column names
        affected_partitions: List of partition value tuples to delete

    Returns:
        Number of directories deleted
    """
    deleted_count = 0

    for partition_values in affected_partitions:
        partition_path = build_partition_path(base_path, partition_cols, partition_values)

        if partition_path.exists():
            try:
                shutil.rmtree(partition_path)
                deleted_count += 1
                logger.debug(f"Deleted partition: {partition_path}")
            except Exception as e:
                logger.warning(f"Failed to delete partition {partition_path}: {e}")

    if deleted_count > 0:
        logger.info(f"Deleted {deleted_count} existing partition directories")

    return deleted_count


def write_with_partition_overwrite(
    df: DataFrame,
    output_path: Path,
    partition_cols: List[str],
    mode: str = "dynamic"
) -> None:
    """
    Write DataFrame with partition-aware overwrite semantics.

    This function emulates Iceberg's dynamic partition overwrite by:
    1. Extracting affected partitions from the DataFrame
    2. Deleting existing directories for those partitions
    3. Writing new data with append mode

    Args:
        df: DataFrame to write
        output_path: Output directory path
        partition_cols: List of partition column names
        mode: Overwrite mode:
            - "dynamic": Only overwrite partitions present in the DataFrame
            - "full": Overwrite entire output directory
    """
    output_path = Path(output_path)

    if mode == "full":
        # Full overwrite - delete entire directory
        if output_path.exists():
            shutil.rmtree(output_path)
            logger.info(f"Deleted entire output directory: {output_path}")

        df.write.mode("overwrite").partitionBy(*partition_cols).parquet(str(output_path))
        logger.info(f"Wrote data with full overwrite to {output_path}")

    elif mode == "dynamic":
        # Dynamic partition overwrite - only delete affected partitions
        affected_partitions = get_affected_partitions(df, partition_cols)
        logger.info(f"Detected {len(affected_partitions)} affected partitions")

        # Delete existing partition directories
        if output_path.exists():
            delete_partition_directories(output_path, partition_cols, affected_partitions)

        # Write new data with append mode (since we deleted affected partitions)
        df.write.mode("append").partitionBy(*partition_cols).parquet(str(output_path))
        logger.info(f"Wrote data with dynamic partition overwrite to {output_path}")

    else:
        raise ValueError(f"Unknown mode: {mode}. Use 'dynamic' or 'full'")


def read_partitioned_parquet(
    spark: SparkSession,
    input_path: Path,
    partition_filter: Optional[dict] = None
) -> DataFrame:
    """
    Read partitioned Parquet files with optional partition filtering.

    Args:
        spark: SparkSession instance
        input_path: Path to partitioned Parquet directory
        partition_filter: Optional dict of partition column -> value filters

    Returns:
        DataFrame with filtered data
    """
    df = spark.read.parquet(str(input_path))

    if partition_filter:
        for col_name, col_value in partition_filter.items():
            if isinstance(col_value, (list, tuple)):
                df = df.filter(col(col_name).isin(col_value))
            else:
                df = df.filter(col(col_name) == col_value)

    return df


def get_existing_partitions(
    base_path: Path,
    partition_cols: List[str]
) -> Set[Tuple]:
    """
    Scan filesystem to get existing partition values.

    Args:
        base_path: Base output directory
        partition_cols: List of partition column names

    Returns:
        Set of tuples, each containing existing partition values
    """
    existing_partitions = set()

    if not base_path.exists():
        return existing_partitions

    def scan_level(current_path: Path, level: int, current_values: List) -> None:
        if level >= len(partition_cols):
            # We've reached the data level
            existing_partitions.add(tuple(current_values))
            return

        expected_prefix = f"{partition_cols[level]}="

        for item in current_path.iterdir():
            if item.is_dir() and item.name.startswith(expected_prefix):
                value_str = item.name[len(expected_prefix):]
                # Try to parse as int, otherwise keep as string
                try:
                    value = int(value_str)
                except ValueError:
                    value = value_str

                scan_level(item, level + 1, current_values + [value])

    scan_level(base_path, 0, [])
    return existing_partitions


def merge_partitions(
    existing_path: Path,
    new_df: DataFrame,
    output_path: Path,
    partition_cols: List[str],
    key_cols: List[str]
) -> None:
    """
    Merge new data with existing partitions (upsert semantics).

    For partitions present in new_df:
    - If key exists in both: use new data
    - If key only in existing: keep existing
    - If key only in new: add new

    Args:
        existing_path: Path to existing partitioned data
        new_df: New data to merge
        output_path: Output path (can be same as existing_path)
        partition_cols: Partition column names
        key_cols: Key columns for merge (unique identifier)
    """
    spark = new_df.sparkSession

    # Get affected partitions from new data
    affected_partitions = get_affected_partitions(new_df, partition_cols)

    if not existing_path.exists():
        # No existing data, just write new
        write_with_partition_overwrite(new_df, output_path, partition_cols, mode="dynamic")
        return

    # Read only affected partitions from existing data
    partition_values_dict = {}
    for partition_values in affected_partitions:
        for col_name, col_value in zip(partition_cols, partition_values):
            if col_name not in partition_values_dict:
                partition_values_dict[col_name] = []
            partition_values_dict[col_name].append(col_value)

    existing_df = read_partitioned_parquet(spark, existing_path, partition_values_dict)

    # Perform merge using left anti join + union
    # Keep existing rows that don't have matching keys in new data
    existing_no_match = existing_df.join(
        new_df.select(key_cols).distinct(),
        key_cols,
        "left_anti"
    )

    # Union: existing without matches + all new data
    merged_df = existing_no_match.unionByName(new_df, allowMissingColumns=True)

    # Write with dynamic partition overwrite
    write_with_partition_overwrite(merged_df, output_path, partition_cols, mode="dynamic")

    logger.info(f"Merged data written to {output_path}")
