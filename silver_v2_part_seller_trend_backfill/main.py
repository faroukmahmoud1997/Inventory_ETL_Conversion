"""
Silver V2 Part Seller Trend Backfill

This job fills gaps in time series data using forward-fill interpolation.

Based on Gwaihir's silver_v2_part_seller_trend_backfill job.

Features:
- Forward-fill gaps with configurable maximum gap sizes
- Weekly: max 6 weeks gap (configurable)
- Monthly: max 3 months gap (configurable)
- Adds `is_backfilled` column for audit/tracking

Inputs:
- silver_v2_part_trends_seller_sku_weekly/
- silver_v2_part_trends_seller_sku_monthly/

Outputs:
- silver_v2_part_trends_seller_sku_weekly_backfilled/
- silver_v2_part_trends_seller_sku_monthly_backfilled/
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession

from config import (
    SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_BACKFILLED_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_BACKFILLED_OUTPUT,
    LOG_BASE_DIR,
    BackfillConfig,
    ensure_directory,
)
from common_utils import (
    create_spark_session,
    augment_dataframe,
    read_parquet,
    df_is_empty,
)
from shared.backfill_utils import backfill_gaps_weekly, backfill_gaps_monthly
from shared.partition_utils import write_with_partition_overwrite

# Configure logging
log_dir = ensure_directory(LOG_BASE_DIR / "silver_v2_part_seller_trend_backfill")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "silver_v2_part_seller_trend_backfill.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("silver_v2_part_seller_trend_backfill")

# Partition columns for seller+SKU level data
# Note: sku may not exist in all datasets
BASE_PARTITION_COLS = ["part_id", "seller_id"]


def get_partition_cols(df):
    """Get partition columns that exist in the DataFrame."""
    cols = BASE_PARTITION_COLS.copy()
    if "sku" in df.columns:
        cols.append("sku")
    return cols

# Value columns to backfill
# Stock-related columns
STOCK_VALUE_COLS = [
    "avg_stock",
    "min_stock",
    "max_stock",
    "avg_lead_time",
    "min_lead_time",
    "max_lead_time",
]

# Price tier columns (7 tiers: 1, 10, 100, 1000, 10000, 100000, 1000000)
PRICE_TIERS = ["1", "10", "100", "1000", "10000", "100000", "1000000"]
PRICE_VALUE_COLS = []
for tier in PRICE_TIERS:
    PRICE_VALUE_COLS.append(f"avg_price_{tier}")
    PRICE_VALUE_COLS.append(f"min_price_{tier}")

# All value columns to backfill
VALUE_COLS = STOCK_VALUE_COLS + PRICE_VALUE_COLS


def process_weekly_backfill(
    spark: SparkSession,
    input_path: Path,
    output_path: Path
) -> None:
    """
    Process weekly data backfill.

    Args:
        spark: SparkSession
        input_path: Path to input weekly data
        output_path: Path for backfilled output
    """
    logger.info(f"Processing weekly backfill from {input_path}")

    # Check if input exists
    if not input_path.exists():
        logger.warning(f"Input path does not exist: {input_path}")
        logger.warning("Skipping weekly backfill")
        return

    # Read input data
    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning(f"No data found in {input_path}")
        return

    input_count = df.count()
    logger.info(f"Read {input_count:,} rows")

    # Get columns that exist in the data
    existing_value_cols = [c for c in VALUE_COLS if c in df.columns]
    partition_cols = get_partition_cols(df)
    logger.info(f"Partition columns: {partition_cols}")
    logger.info(f"Backfilling columns: {existing_value_cols}")

    # Check if backfilling is enabled
    if not BackfillConfig.ENABLE_BACKFILLING:
        logger.info("Backfilling disabled - adding is_backfilled=False column only")
        from pyspark.sql.functions import lit
        df = df.withColumn("is_backfilled", lit(False))
    else:
        # Apply backfill logic
        logger.info(f"Applying weekly backfill (max gap: {BackfillConfig.MAX_GAP_SIZE_WEEKS} weeks)")
        df = backfill_gaps_weekly(
            df=df,
            partition_cols=partition_cols,
            value_cols=existing_value_cols
        )

    # Add metadata
    df = augment_dataframe(df)

    output_count = df.count()
    backfilled_count = df.filter("is_backfilled = true").count() if "is_backfilled" in df.columns else 0

    logger.info(f"Output: {output_count:,} rows ({backfilled_count:,} backfilled)")

    # Write output with partition overwrite
    logger.info(f"Writing to {output_path}")
    write_with_partition_overwrite(df, output_path, ["year", "week_number"], mode="dynamic")


def process_monthly_backfill(
    spark: SparkSession,
    input_path: Path,
    output_path: Path
) -> None:
    """
    Process monthly data backfill.

    Args:
        spark: SparkSession
        input_path: Path to input monthly data
        output_path: Path for backfilled output
    """
    logger.info(f"Processing monthly backfill from {input_path}")

    # Check if input exists
    if not input_path.exists():
        logger.warning(f"Input path does not exist: {input_path}")
        logger.warning("Skipping monthly backfill")
        return

    # Read input data
    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning(f"No data found in {input_path}")
        return

    input_count = df.count()
    logger.info(f"Read {input_count:,} rows")

    # Get columns that exist in the data
    existing_value_cols = [c for c in VALUE_COLS if c in df.columns]
    partition_cols = get_partition_cols(df)
    logger.info(f"Partition columns: {partition_cols}")
    logger.info(f"Backfilling columns: {existing_value_cols}")

    # Check if backfilling is enabled
    if not BackfillConfig.ENABLE_BACKFILLING:
        logger.info("Backfilling disabled - adding is_backfilled=False column only")
        from pyspark.sql.functions import lit
        df = df.withColumn("is_backfilled", lit(False))
    else:
        # Apply backfill logic
        logger.info(f"Applying monthly backfill (max gap: {BackfillConfig.MAX_GAP_SIZE_MONTHS} months)")
        df = backfill_gaps_monthly(
            df=df,
            partition_cols=partition_cols,
            value_cols=existing_value_cols
        )

    # Add metadata
    df = augment_dataframe(df)

    output_count = df.count()
    backfilled_count = df.filter("is_backfilled = true").count() if "is_backfilled" in df.columns else 0

    logger.info(f"Output: {output_count:,} rows ({backfilled_count:,} backfilled)")

    # Write output with partition overwrite
    logger.info(f"Writing to {output_path}")
    write_with_partition_overwrite(df, output_path, ["year", "month_number"], mode="dynamic")


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Silver V2 Part Seller Trend Backfill")
    logger.info("=" * 60)
    logger.info(f"Backfill Config:")
    logger.info(f"  - Enabled: {BackfillConfig.ENABLE_BACKFILLING}")
    logger.info(f"  - Max gap (weeks): {BackfillConfig.MAX_GAP_SIZE_WEEKS}")
    logger.info(f"  - Max gap (months): {BackfillConfig.MAX_GAP_SIZE_MONTHS}")

    start_time = datetime.now()

    try:
        # Create Spark session
        spark = create_spark_session("silver_v2_part_seller_trend_backfill")

        # Process weekly data
        process_weekly_backfill(
            spark=spark,
            input_path=SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT,
            output_path=SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_BACKFILLED_OUTPUT
        )

        # Process monthly data
        process_monthly_backfill(
            spark=spark,
            input_path=SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT,
            output_path=SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_BACKFILLED_OUTPUT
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
