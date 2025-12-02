"""
Gold V2 Part Seller Trend Load

This job loads seller-level trends to PostgreSQL:
- part_seller_trends_weekly
- part_seller_trends_monthly

Inputs:
- silver_v2_part_trends_seller_weekly/
- silver_v2_part_trends_seller_monthly/

Outputs:
- PostgreSQL: {schema}.part_seller_trends_weekly
- PostgreSQL: {schema}.part_seller_trends_monthly

TODO: Implement in Phase 4
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, expr
from pyspark.sql.types import StringType

from config import (
    SILVER_V2_PART_TRENDS_SELLER_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_SELLER_MONTHLY_OUTPUT,
    LOG_BASE_DIR,
    PostgresConfig,
    ensure_directory,
)
from common_utils import (
    create_spark_session,
    read_parquet,
    df_is_empty,
)
from shared.postgres_copy_utils import load_large_dataset

# Configure logging
log_dir = ensure_directory(LOG_BASE_DIR / "gold_v2_part_seller_trend_load")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "gold_v2_part_seller_trend_load.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("gold_v2_part_seller_trend_load")

# Target table names
WEEKLY_TABLE = "part_seller_trends_weekly"
MONTHLY_TABLE = "part_seller_trends_monthly"

# Price tier columns
PRICE_TIERS = ["1", "10", "100", "1000", "10000", "100000", "1000000"]


def generate_uuid() -> str:
    """Generate UUID expression for Spark."""
    return expr("uuid()")


def prepare_seller_trends(df: DataFrame, granularity: str) -> DataFrame:
    """
    Prepare seller trend data for PostgreSQL.

    Adds:
    - id (UUID)
    - week DATE (from year + week_number) or month DATE (from year + month_number)

    Args:
        df: Input DataFrame
        granularity: 'weekly' or 'monthly'

    Returns:
        Prepared DataFrame
    """
    # Add UUID for id column
    df = df.withColumn("id", expr("uuid()"))

    # Convert year + period to DATE
    if granularity == "weekly":
        # Convert year + week_number to week DATE (first day of week)
        df = df.withColumn(
            "week",
            expr("date_add(to_date(concat(year, '-01-01')), (week_number - 1) * 7)")
        )
    else:  # monthly
        # Convert year + month_number to month DATE (first day of month)
        df = df.withColumn(
            "month",
            expr("to_date(concat(year, '-', lpad(month_number, 2, '0'), '-01'))")
        )

    return df


def load_weekly_seller_trends(spark: SparkSession) -> int:
    """Load weekly seller trends to PostgreSQL."""
    input_path = SILVER_V2_PART_TRENDS_SELLER_WEEKLY_OUTPUT

    if not input_path.exists():
        logger.warning(f"Weekly seller trends not found: {input_path}")
        return 0

    logger.info(f"Loading weekly seller trends from {input_path}")

    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No weekly seller trend data found")
        return 0

    # Prepare for PostgreSQL
    df = prepare_seller_trends(df, "weekly")

    # Select columns for output
    output_cols = ["id", "part_id", "seller_id", "week"]

    # Add stock/lead time columns if they exist
    for col_name in ["avg_stock", "min_stock", "max_stock", "avg_lead_time", "min_lead_time", "max_lead_time"]:
        if col_name in df.columns:
            output_cols.append(col_name)

    # Add price tier columns
    for tier in PRICE_TIERS:
        for prefix in ["avg_price_", "min_price_"]:
            col_name = f"{prefix}{tier}"
            if col_name in df.columns:
                output_cols.append(col_name)

    # Add metadata
    if "processing_timestamp" in df.columns:
        output_cols.append("processing_timestamp")

    # Select only existing columns
    existing_cols = [c for c in output_cols if c in df.columns]
    df = df.select(existing_cols)

    row_count = df.count()
    logger.info(f"Loading {row_count:,} weekly seller trend records")

    loaded = load_large_dataset(
        df=df,
        table_name=WEEKLY_TABLE,
        schema_name=PostgresConfig.SCHEMA,
        use_jdbc_for_small=True
    )

    logger.info(f"Loaded {loaded:,} records to {WEEKLY_TABLE}")
    return loaded


def load_monthly_seller_trends(spark: SparkSession) -> int:
    """Load monthly seller trends to PostgreSQL."""
    input_path = SILVER_V2_PART_TRENDS_SELLER_MONTHLY_OUTPUT

    if not input_path.exists():
        logger.warning(f"Monthly seller trends not found: {input_path}")
        return 0

    logger.info(f"Loading monthly seller trends from {input_path}")

    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No monthly seller trend data found")
        return 0

    # Prepare for PostgreSQL
    df = prepare_seller_trends(df, "monthly")

    # Select columns for output
    output_cols = ["id", "part_id", "seller_id", "month"]

    # Add stock/lead time columns if they exist
    for col_name in ["avg_stock", "min_stock", "max_stock", "avg_lead_time", "min_lead_time", "max_lead_time"]:
        if col_name in df.columns:
            output_cols.append(col_name)

    # Add price tier columns
    for tier in PRICE_TIERS:
        for prefix in ["avg_price_", "min_price_"]:
            col_name = f"{prefix}{tier}"
            if col_name in df.columns:
                output_cols.append(col_name)

    # Add metadata
    if "processing_timestamp" in df.columns:
        output_cols.append("processing_timestamp")

    # Select only existing columns
    existing_cols = [c for c in output_cols if c in df.columns]
    df = df.select(existing_cols)

    row_count = df.count()
    logger.info(f"Loading {row_count:,} monthly seller trend records")

    loaded = load_large_dataset(
        df=df,
        table_name=MONTHLY_TABLE,
        schema_name=PostgresConfig.SCHEMA,
        use_jdbc_for_small=True
    )

    logger.info(f"Loaded {loaded:,} records to {MONTHLY_TABLE}")
    return loaded


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Gold V2 Part Seller Trend Load")
    logger.info("=" * 60)
    logger.info(f"Target: {PostgresConfig.HOST}:{PostgresConfig.PORT}/{PostgresConfig.DATABASE}")
    logger.info(f"Schema: {PostgresConfig.SCHEMA}")

    start_time = datetime.now()

    try:
        spark = create_spark_session("gold_v2_part_seller_trend_load", include_jdbc=True)

        weekly_loaded = load_weekly_seller_trends(spark)
        monthly_loaded = load_monthly_seller_trends(spark)

        total_loaded = weekly_loaded + monthly_loaded
        elapsed = (datetime.now() - start_time).total_seconds()

        logger.info(f"Total loaded: {total_loaded:,} records")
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
