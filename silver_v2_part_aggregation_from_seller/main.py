"""
Silver V2 Part Aggregation From Seller

This job performs two-stage hierarchical aggregation:
1. SKU → Seller: Average metrics across SKUs for each (part_id, seller_id)
2. Seller → Part: Aggregate across sellers to get part-level trends with seller_count

Based on Gwaihir's silver_v2_part_aggregation_from_seller job.

Inputs:
- silver_v2_part_trends_seller_sku_weekly_backfilled/
- silver_v2_part_trends_seller_sku_monthly_backfilled/

Outputs:
- silver_v2_part_trends_seller_weekly/ (intermediate)
- silver_v2_part_trends_seller_monthly/ (intermediate)
- silver_v2_part_trends_weekly/ (final)
- silver_v2_part_trends_monthly/ (final)
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, avg, min as spark_min, max as spark_max, sum as spark_sum,
    countDistinct, lit, when, coalesce
)

from config import (
    SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_BACKFILLED_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_BACKFILLED_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_MONTHLY_OUTPUT,
    SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT,
    LOG_BASE_DIR,
    ensure_directory,
)
from common_utils import (
    create_spark_session,
    augment_dataframe,
    read_parquet,
    df_is_empty,
)
from shared.partition_utils import write_with_partition_overwrite

# Configure logging
log_dir = ensure_directory(LOG_BASE_DIR / "silver_v2_part_aggregation_from_seller")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "silver_v2_part_aggregation_from_seller.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("silver_v2_part_aggregation_from_seller")

# Metric columns to aggregate
# Stock-related columns (use average)
STOCK_METRIC_COLS = [
    "avg_stock",
    "min_stock",
    "max_stock",
    "avg_lead_time",
    "min_lead_time",
    "max_lead_time",
]

# Price tier columns (7 tiers: 1, 10, 100, 1000, 10000, 100000, 1000000)
PRICE_TIERS = ["1", "10", "100", "1000", "10000", "100000", "1000000"]

# Price-related columns - avg and min for each tier
PRICE_METRIC_COLS = []
for tier in PRICE_TIERS:
    PRICE_METRIC_COLS.append(f"avg_price_{tier}")
    PRICE_METRIC_COLS.append(f"min_price_{tier}")

# All metric columns
ALL_METRIC_COLS = STOCK_METRIC_COLS + PRICE_METRIC_COLS


def aggregate_sku_to_seller(
    df: DataFrame,
    time_cols: list
) -> DataFrame:
    """
    Stage 1: Aggregate from SKU level to Seller level.

    Groups by (part_id, seller_id, year, week/month) and averages metrics.

    Args:
        df: Input DataFrame at SKU level
        time_cols: Time dimension columns ['year', 'week_number'] or ['year', 'month_number']

    Returns:
        DataFrame at seller level
    """
    group_cols = ["part_id", "seller_id"] + time_cols

    # Build aggregation expressions
    agg_exprs = []

    for col_name in STOCK_METRIC_COLS:
        if col_name in df.columns:
            agg_exprs.append(avg(col_name).alias(col_name))

    for col_name in PRICE_METRIC_COLS:
        if col_name in df.columns:
            agg_exprs.append(avg(col_name).alias(col_name))

    # Perform aggregation
    seller_df = df.groupBy(group_cols).agg(*agg_exprs)

    logger.info(f"Aggregated SKU → Seller: {seller_df.count():,} rows")

    return seller_df


def aggregate_seller_to_part(
    df: DataFrame,
    time_cols: list
) -> DataFrame:
    """
    Stage 2: Aggregate from Seller level to Part level.

    Groups by (part_id, year, week/month) and aggregates across sellers.
    Adds seller_count metric.

    Args:
        df: Input DataFrame at seller level
        time_cols: Time dimension columns

    Returns:
        DataFrame at part level with seller_count
    """
    group_cols = ["part_id"] + time_cols

    # Build aggregation expressions
    agg_exprs = [
        countDistinct("seller_id").alias("seller_count")
    ]

    for col_name in STOCK_METRIC_COLS:
        if col_name in df.columns:
            # Two-step average: avg per seller, then across sellers
            agg_exprs.append(avg(col_name).alias(col_name))

    for col_name in PRICE_METRIC_COLS:
        if col_name in df.columns:
            # Use avg/min/max appropriately based on column name
            if col_name.startswith("avg_"):
                agg_exprs.append(avg(col_name).alias(col_name))
            elif col_name.startswith("min_"):
                agg_exprs.append(spark_min(col_name).alias(col_name))
            elif col_name.startswith("max_"):
                agg_exprs.append(spark_max(col_name).alias(col_name))

    # Perform aggregation
    part_df = df.groupBy(group_cols).agg(*agg_exprs)

    logger.info(f"Aggregated Seller → Part: {part_df.count():,} rows")

    return part_df


def process_granularity(
    spark: SparkSession,
    input_path: Path,
    seller_output_path: Path,
    part_output_path: Path,
    time_cols: list,
    granularity: str
) -> None:
    """
    Process one granularity (weekly or monthly).

    Args:
        spark: SparkSession
        input_path: Path to backfilled SKU-level data
        seller_output_path: Output path for seller-level data
        part_output_path: Output path for part-level data
        time_cols: Time dimension columns
        granularity: 'weekly' or 'monthly'
    """
    logger.info(f"Processing {granularity} data from {input_path}")

    # Check if input exists
    if not input_path.exists():
        logger.warning(f"Input path does not exist: {input_path}")
        logger.warning(f"Skipping {granularity} aggregation")
        return

    # Read backfilled SKU-level data
    sku_df = read_parquet(spark, input_path)

    if df_is_empty(sku_df):
        logger.warning(f"No data found in {input_path}")
        return

    row_count = sku_df.count()
    logger.info(f"Read {row_count:,} rows from {input_path}")

    # Stage 1: SKU → Seller
    seller_df = aggregate_sku_to_seller(sku_df, time_cols)
    seller_df = augment_dataframe(seller_df)

    # Write seller-level results
    logger.info(f"Writing seller-level {granularity} data to {seller_output_path}")
    write_with_partition_overwrite(seller_df, seller_output_path, time_cols, mode="dynamic")

    # Stage 2: Seller → Part
    part_df = aggregate_seller_to_part(seller_df, time_cols)
    part_df = augment_dataframe(part_df)

    # Write part-level results
    logger.info(f"Writing part-level {granularity} data to {part_output_path}")
    write_with_partition_overwrite(part_df, part_output_path, time_cols, mode="dynamic")


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Silver V2 Part Aggregation From Seller")
    logger.info("=" * 60)

    start_time = datetime.now()

    try:
        # Create Spark session
        spark = create_spark_session("silver_v2_part_aggregation_from_seller")

        # Process weekly data
        process_granularity(
            spark=spark,
            input_path=SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_BACKFILLED_OUTPUT,
            seller_output_path=SILVER_V2_PART_TRENDS_SELLER_WEEKLY_OUTPUT,
            part_output_path=SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT,
            time_cols=["year", "week_number"],
            granularity="weekly"
        )

        # Process monthly data
        process_granularity(
            spark=spark,
            input_path=SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_BACKFILLED_OUTPUT,
            seller_output_path=SILVER_V2_PART_TRENDS_SELLER_MONTHLY_OUTPUT,
            part_output_path=SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT,
            time_cols=["year", "month_number"],
            granularity="monthly"
        )

        elapsed = (datetime.now() - start_time).total_seconds()
        logger.info(f"Completed in {elapsed:.1f} seconds")
        logger.info("=" * 60)

    except Exception as e:
        logger.error(f"Job failed: {e}", exc_info=True)
        raise
    finally:
        if 'spark' in locals():
            spark.stop()


if __name__ == "__main__":
    main()
