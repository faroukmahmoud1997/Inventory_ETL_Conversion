"""
Silver V2 Seller SKU Trend Aggregation

This job creates seller/SKU level trends from cleansed price events.
This is the foundation for the V2 pipeline.

Inputs:
- silver_part_price_events_cleansed/

Outputs:
- silver_v2_part_trends_seller_sku_weekly/
- silver_v2_part_trends_seller_sku_monthly/
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    col, avg, min as spark_min, max as spark_max,
    year, month, weekofyear, count, first
)

from config import (
    SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT,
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
log_dir = ensure_directory(LOG_BASE_DIR / "silver_v2_seller_sku_trend_aggregation")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "silver_v2_seller_sku_trend_aggregation.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("silver_v2_seller_sku_trend_aggregation")


def create_weekly_trends(df: DataFrame) -> DataFrame:
    """
    Create weekly seller/SKU level trends.

    Groups by (part_id, seller_id, sku, year, week_number) and aggregates metrics.

    Args:
        df: Cleansed price events DataFrame

    Returns:
        Weekly trends at seller/SKU level
    """
    # Add time columns
    df = df.withColumn("year", year("last_checked_ts"))
    df = df.withColumn("week_number", weekofyear("last_checked_ts"))

    # Group columns
    group_cols = ["part_id", "seller_id", "year", "week_number"]

    # Add sku if available
    if "sku" in df.columns:
        group_cols.insert(2, "sku")

    # Price tier columns
    price_tiers = ["price_1", "price_10", "price_100", "price_1000", "price_10000", "price_100000", "price_1000000"]

    # Build aggregation expressions
    agg_exprs = [
        # Stock metrics
        avg("stock").alias("avg_stock"),
        spark_min("stock").alias("min_stock"),
        spark_max("stock").alias("max_stock"),

        # Lead time metrics
        avg("lead_time").alias("avg_lead_time"),
        spark_min("lead_time").alias("min_lead_time"),
        spark_max("lead_time").alias("max_lead_time"),

        # Count of records
        count("*").alias("record_count"),
    ]

    # Add price tier aggregations (avg and min for each tier)
    for price_col in price_tiers:
        if price_col in df.columns:
            agg_exprs.append(avg(price_col).alias(f"avg_{price_col}"))
            agg_exprs.append(spark_min(price_col).alias(f"min_{price_col}"))

    # Add seller_name if available
    if "seller_name" in df.columns:
        agg_exprs.append(first("seller_name").alias("seller_name"))

    # Perform aggregation
    weekly_df = df.groupBy(group_cols).agg(*agg_exprs)

    return weekly_df


def create_monthly_trends(df: DataFrame) -> DataFrame:
    """
    Create monthly seller/SKU level trends.

    Groups by (part_id, seller_id, sku, year, month_number) and aggregates metrics.

    Args:
        df: Cleansed price events DataFrame

    Returns:
        Monthly trends at seller/SKU level
    """
    # Add time columns
    df = df.withColumn("year", year("last_checked_ts"))
    df = df.withColumn("month_number", month("last_checked_ts"))

    # Group columns
    group_cols = ["part_id", "seller_id", "year", "month_number"]

    # Add sku if available
    if "sku" in df.columns:
        group_cols.insert(2, "sku")

    # Price tier columns
    price_tiers = ["price_1", "price_10", "price_100", "price_1000", "price_10000", "price_100000", "price_1000000"]

    # Build aggregation expressions
    agg_exprs = [
        # Stock metrics
        avg("stock").alias("avg_stock"),
        spark_min("stock").alias("min_stock"),
        spark_max("stock").alias("max_stock"),

        # Lead time metrics
        avg("lead_time").alias("avg_lead_time"),
        spark_min("lead_time").alias("min_lead_time"),
        spark_max("lead_time").alias("max_lead_time"),

        # Count of records
        count("*").alias("record_count"),
    ]

    # Add price tier aggregations (avg and min for each tier)
    for price_col in price_tiers:
        if price_col in df.columns:
            agg_exprs.append(avg(price_col).alias(f"avg_{price_col}"))
            agg_exprs.append(spark_min(price_col).alias(f"min_{price_col}"))

    # Add seller_name if available
    if "seller_name" in df.columns:
        agg_exprs.append(first("seller_name").alias("seller_name"))

    # Perform aggregation
    monthly_df = df.groupBy(group_cols).agg(*agg_exprs)

    return monthly_df


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Silver V2 Seller SKU Trend Aggregation")
    logger.info("=" * 60)

    start_time = datetime.now()

    try:
        # Create Spark session
        spark = create_spark_session("silver_v2_seller_sku_trend_aggregation")

        # Check input exists
        input_path = SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT
        if not input_path.exists():
            logger.error(f"Input path does not exist: {input_path}")
            logger.error("Run silver_part_price_events_cleanse first")
            raise FileNotFoundError(f"Input not found: {input_path}")

        # Read cleansed price events
        logger.info(f"Reading cleansed price events from {input_path}")
        df = read_parquet(spark, input_path)

        if df_is_empty(df):
            logger.warning("No data found in cleansed price events")
            return

        row_count = df.count()
        logger.info(f"Read {row_count:,} cleansed price event records")
        logger.info(f"Columns: {df.columns}")

        # Create weekly trends
        logger.info("Creating weekly seller/SKU trends...")
        weekly_df = create_weekly_trends(df)
        weekly_df = augment_dataframe(weekly_df)

        weekly_count = weekly_df.count()
        logger.info(f"Created {weekly_count:,} weekly trend records")

        # Write weekly output
        logger.info(f"Writing weekly trends to {SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT}")
        write_with_partition_overwrite(
            weekly_df,
            SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT,
            ["year", "week_number"],
            mode="dynamic"
        )

        # Create monthly trends
        logger.info("Creating monthly seller/SKU trends...")
        monthly_df = create_monthly_trends(df)
        monthly_df = augment_dataframe(monthly_df)

        monthly_count = monthly_df.count()
        logger.info(f"Created {monthly_count:,} monthly trend records")

        # Write monthly output
        logger.info(f"Writing monthly trends to {SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT}")
        write_with_partition_overwrite(
            monthly_df,
            SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT,
            ["year", "month_number"],
            mode="dynamic"
        )

        elapsed = (datetime.now() - start_time).total_seconds()
        logger.info(f"Weekly records: {weekly_count:,}")
        logger.info(f"Monthly records: {monthly_count:,}")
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
