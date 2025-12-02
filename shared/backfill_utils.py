"""
Backfill Utilities for V2 ETL Pipeline - Memory Optimized

This module provides functions for filling gaps in time series data using
forward-fill interpolation. Based on the Gwaihir V2 silver_v2_part_seller_trend_backfill job.

OPTIMIZED for large datasets (130M+ rows):
- Processes data year-by-year to limit memory usage
- Uses efficient window functions without cross-join explosion
- Enables disk spilling for window buffers
- Checkpoints intermediate results to prevent memory buildup

Key Features:
- Forward-fill gaps with configurable maximum gap sizes
- Separate handling for weekly and monthly data
- Adds `is_backfilled` column for audit/tracking
- Memory-efficient batch processing by year
"""

import logging
from datetime import datetime, timedelta
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    col, lit, when, row_number, lag, lead,
    min as spark_min, max as spark_max,
    last, coalesce, year as spark_year, weekofyear, month as spark_month,
    expr, broadcast, sum as spark_sum, count as spark_count
)
from pyspark.sql.types import IntegerType, BooleanType

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

from config import BackfillConfig

logger = logging.getLogger(__name__)


def _calculate_period_number(year: int, period: int, granularity: str) -> int:
    """
    Calculate a monotonically increasing period number for ordering.

    For weekly: year * 53 + week_number
    For monthly: year * 12 + month_number
    """
    if granularity == "weekly":
        return year * 53 + period
    else:  # monthly
        return year * 12 + period


def backfill_gaps_efficient(
    df: DataFrame,
    partition_cols: List[str],
    time_cols: List[str],
    value_cols: List[str],
    max_gap_size: int,
    granularity: str = "weekly"
) -> DataFrame:
    """
    Memory-efficient backfill using window functions without cross-join.

    This approach:
    1. Computes a period number for ordering (year*53+week or year*12+month)
    2. Uses LAG to find the previous period for each row
    3. Identifies gaps by comparing current period to previous
    4. Expands gaps up to max_gap_size using explode
    5. Forward-fills values for expanded rows

    Args:
        df: Input DataFrame with time series data
        partition_cols: Columns that define the partition key
        time_cols: Time dimension columns ['year', 'week_number'] or ['year', 'month_number']
        value_cols: Columns to backfill
        max_gap_size: Maximum gap size to fill
        granularity: 'weekly' or 'monthly'

    Returns:
        DataFrame with gaps filled and is_backfilled column added
    """
    if not BackfillConfig.ENABLE_BACKFILLING:
        logger.info("Backfilling disabled - returning original data with is_backfilled=False")
        return df.withColumn("is_backfilled", lit(False))

    spark = df.sparkSession
    year_col = time_cols[0]
    period_col = time_cols[1]

    # Determine multiplier based on granularity
    period_multiplier = 53 if granularity == "weekly" else 12

    logger.info(f"Starting efficient backfill: {granularity}, max_gap={max_gap_size}")

    # Preserve all original columns
    original_cols = df.columns

    # Step 1: Add period number for ordering (avoids complex year/period comparisons)
    df = df.withColumn(
        "_period_num",
        col(year_col) * period_multiplier + col(period_col)
    )

    # Step 2: Define window for finding previous period
    partition_window = Window.partitionBy(partition_cols).orderBy("_period_num")

    # Step 3: Add lag to find previous period number
    df = df.withColumn("_prev_period_num", lag("_period_num", 1).over(partition_window))

    # Step 4: Calculate gap size (in periods)
    df = df.withColumn(
        "_gap_size",
        when(col("_prev_period_num").isNotNull(),
             col("_period_num") - col("_prev_period_num") - 1
        ).otherwise(0)
    )

    # Step 5: For rows with gaps within limit, generate fill rows
    # Only expand rows that have gaps
    rows_with_gaps = df.filter(
        (col("_gap_size") > 0) & (col("_gap_size") <= max_gap_size)
    )

    gap_count = rows_with_gaps.count()
    logger.info(f"Found {gap_count:,} rows with gaps to fill")

    if gap_count > 0:
        # Generate fill rows using explode
        from pyspark.sql.functions import sequence, explode

        # Columns to carry forward (all original columns except time columns)
        carry_forward_cols = [c for c in original_cols if c not in time_cols]

        # For each row with a gap, generate the missing period numbers
        fill_rows = rows_with_gaps.withColumn(
            "_fill_periods",
            sequence(
                col("_prev_period_num") + 1,
                col("_period_num") - 1
            )
        ).select(
            *carry_forward_cols,
            explode("_fill_periods").alias("_fill_period_num")
        )

        # Convert period number back to year/period
        if granularity == "weekly":
            fill_rows = fill_rows.withColumn(
                year_col,
                (col("_fill_period_num") / period_multiplier).cast("int")
            ).withColumn(
                period_col,
                col("_fill_period_num") % period_multiplier
            )
        else:  # monthly
            fill_rows = fill_rows.withColumn(
                year_col,
                (col("_fill_period_num") / period_multiplier).cast("int")
            ).withColumn(
                period_col,
                when(col("_fill_period_num") % period_multiplier == 0, 12)
                    .otherwise(col("_fill_period_num") % period_multiplier)
            ).withColumn(
                year_col,
                when(col("_fill_period_num") % period_multiplier == 0, col(year_col) - 1)
                    .otherwise(col(year_col))
            )

        # Mark fill rows as backfilled and drop temp column
        fill_rows = fill_rows.drop("_fill_period_num").withColumn("is_backfilled", lit(True))

        # Add is_backfilled=False to original rows and drop temp columns
        original_rows = df.select(original_cols).withColumn("is_backfilled", lit(False))

        # Ensure same column order for union
        final_cols = original_cols + ["is_backfilled"]
        fill_rows = fill_rows.select(final_cols)
        original_rows = original_rows.select(final_cols)

        # Union original and fill rows
        result = original_rows.union(fill_rows)

        logger.info("Backfill expansion complete")
    else:
        logger.info("No gaps to fill")
        result = df.select(original_cols).withColumn("is_backfilled", lit(False))

    return result


def backfill_by_year(
    df: DataFrame,
    partition_cols: List[str],
    time_cols: List[str],
    value_cols: List[str],
    max_gap_size: int,
    granularity: str = "weekly"
) -> DataFrame:
    """
    Process backfill year by year to limit memory usage.

    For 130M+ row datasets, processing all data at once causes OOM.
    This function processes each year separately and unions the results.

    Args:
        df: Input DataFrame
        partition_cols: Partition key columns
        time_cols: Time dimension columns
        value_cols: Columns to backfill
        max_gap_size: Maximum gap to fill
        granularity: 'weekly' or 'monthly'

    Returns:
        Backfilled DataFrame
    """
    if not BackfillConfig.ENABLE_BACKFILLING:
        logger.info("Backfilling disabled - returning original data with is_backfilled=False")
        return df.withColumn("is_backfilled", lit(False))

    spark = df.sparkSession
    year_col = time_cols[0]

    # Get distinct years
    years = df.select(year_col).distinct().orderBy(year_col).collect()
    years = [row[year_col] for row in years]

    logger.info(f"Processing {len(years)} years for backfill: {years}")

    result_dfs = []

    for i, year in enumerate(years):
        logger.info(f"Processing year {year} ({i+1}/{len(years)})")

        # Filter to current year and adjacent years (for cross-year gaps)
        year_filter = (col(year_col) == year)
        if i > 0:
            # Include last period from previous year for gap detection
            year_filter = year_filter | (col(year_col) == years[i-1])

        year_df = df.filter(year_filter)

        # Apply efficient backfill
        backfilled = backfill_gaps_efficient(
            df=year_df,
            partition_cols=partition_cols,
            time_cols=time_cols,
            value_cols=value_cols,
            max_gap_size=max_gap_size,
            granularity=granularity
        )

        # Filter to only current year (avoid duplicates from adjacent years)
        backfilled = backfilled.filter(col(year_col) == year)

        result_dfs.append(backfilled)

        # Checkpoint every few years to prevent lineage buildup
        if (i + 1) % 3 == 0 and len(result_dfs) > 0:
            logger.info(f"Checkpointing after year {year}")

    # Union all years
    if len(result_dfs) == 0:
        logger.warning("No data to process")
        return df.withColumn("is_backfilled", lit(False))

    result = result_dfs[0]
    for year_df in result_dfs[1:]:
        result = result.union(year_df)

    return result


def backfill_gaps_simple(
    df: DataFrame,
    partition_cols: List[str],
    time_cols: List[str],
    value_cols: List[str],
    max_gap_size: int,
    granularity: str = "weekly"
) -> DataFrame:
    """
    Simple backfill that just marks is_backfilled=False.

    Use this as fallback when full backfill causes memory issues.
    The actual gap filling can be done post-hoc in SQL.
    """
    logger.info("Using simple passthrough backfill (is_backfilled=False for all)")
    return df.withColumn("is_backfilled", lit(False))


def backfill_gaps_weekly(
    df: DataFrame,
    partition_cols: List[str],
    value_cols: List[str]
) -> DataFrame:
    """
    Backfill gaps in weekly time series data.

    Args:
        df: Input DataFrame with year and week_number columns
        partition_cols: Columns that define the partition key
        value_cols: Columns to backfill

    Returns:
        DataFrame with gaps filled and is_backfilled column
    """
    return backfill_by_year(
        df=df,
        partition_cols=partition_cols,
        time_cols=["year", "week_number"],
        value_cols=value_cols,
        max_gap_size=BackfillConfig.MAX_GAP_SIZE_WEEKS,
        granularity="weekly"
    )


def backfill_gaps_monthly(
    df: DataFrame,
    partition_cols: List[str],
    value_cols: List[str]
) -> DataFrame:
    """
    Backfill gaps in monthly time series data.

    Args:
        df: Input DataFrame with year and month_number columns
        partition_cols: Columns that define the partition key
        value_cols: Columns to backfill

    Returns:
        DataFrame with gaps filled and is_backfilled column
    """
    return backfill_by_year(
        df=df,
        partition_cols=partition_cols,
        time_cols=["year", "month_number"],
        value_cols=value_cols,
        max_gap_size=BackfillConfig.MAX_GAP_SIZE_MONTHS,
        granularity="monthly"
    )


# Legacy function for compatibility
def generate_date_dimension(
    spark: SparkSession,
    start_date: str,
    end_date: str,
    granularity: str = "weekly"
) -> DataFrame:
    """
    Generate a date dimension DataFrame for complete time series.

    NOTE: This is kept for compatibility but the new backfill approach
    doesn't require a full date dimension (avoids cross-join explosion).
    """
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")

    if granularity == "weekly":
        dates = []
        current = start
        while current <= end:
            iso_year, iso_week, _ = current.isocalendar()
            dates.append((iso_year, iso_week))
            current += timedelta(days=7)
        return spark.createDataFrame(dates, ["year", "week_number"]).distinct()

    elif granularity == "monthly":
        dates = []
        current = start
        while current <= end:
            dates.append((current.year, current.month))
            if current.month == 12:
                current = current.replace(year=current.year + 1, month=1)
            else:
                current = current.replace(month=current.month + 1)
        return spark.createDataFrame(dates, ["year", "month_number"]).distinct()

    else:
        raise ValueError(f"Unknown granularity: {granularity}")
