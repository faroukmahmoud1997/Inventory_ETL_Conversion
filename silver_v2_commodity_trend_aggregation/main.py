"""
Silver V2 Commodity Trend Aggregation

This job aggregates part-level trends to commodity-level trends.

Inputs:
- silver_v2_part_trends_weekly/
- silver_v2_part_trends_monthly/
- parts_enriched/ (for part_id to commodity_id mapping)
- silver_part_dimensions/dim_commodity (for commodity names)

Outputs:
- silver_v2_commodity_trends_weekly/
- silver_v2_commodity_trends_monthly/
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
    count, countDistinct, lit, coalesce
)

from config import (
    SILVER_PART_DIMENSIONS_OUTPUT,
    SILVER_PARTS_ENRICHED_OUTPUT,
    SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT,
    SILVER_V2_COMMODITY_TRENDS_WEEKLY_OUTPUT,
    SILVER_V2_COMMODITY_TRENDS_MONTHLY_OUTPUT,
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

# Price tier columns (7 tiers: 1, 10, 100, 1000, 10000, 100000, 1000000)
PRICE_TIERS = ["1", "10", "100", "1000", "10000", "100000", "1000000"]

# Configure logging
log_dir = ensure_directory(LOG_BASE_DIR / "silver_v2_commodity_trend_aggregation")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "silver_v2_commodity_trend_aggregation.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("silver_v2_commodity_trend_aggregation")


def load_commodity_mapping(spark: SparkSession) -> DataFrame:
    """
    Load commodity mapping from enriched parts and commodity dimension.

    The dimension structure is:
    - parts_enriched: part_id, commodity_id, subcommodity_id, subsubcommodity_id
    - dim_commodity: id, name, level, parent_id
      - level 0: commodity
      - level 1: subcommodity
      - level 2: subsubcommodity (used as 'category')

    Returns:
        DataFrame with: part_id, commodity, subcommodity, category
    """
    enriched_path = SILVER_PARTS_ENRICHED_OUTPUT
    dim_commodity_path = SILVER_PART_DIMENSIONS_OUTPUT / "dim_commodity"

    # Check paths exist
    if not enriched_path.exists():
        logger.warning(f"Enriched parts not found: {enriched_path}")
        return None

    if not dim_commodity_path.exists():
        logger.warning(f"Commodity dimension not found: {dim_commodity_path}")
        return None

    # Read enriched parts (has FK IDs)
    enriched_df = read_parquet(spark, enriched_path)

    if df_is_empty(enriched_df):
        logger.warning("No enriched parts data found")
        return None

    logger.info(f"Loaded {enriched_df.count():,} enriched part records")
    logger.info(f"Enriched columns: {enriched_df.columns}")

    # Read commodity dimension
    dim_df = read_parquet(spark, dim_commodity_path)

    if df_is_empty(dim_df):
        logger.warning("No commodity dimension data found")
        return None

    logger.info(f"Loaded {dim_df.count():,} commodity dimension records")

    # Create separate lookups for each level
    # Level 0: commodity
    commodity_lookup = dim_df.filter(col("level") == 0).select(
        col("id").alias("commodity_id"),
        col("name").alias("commodity")
    )

    # Level 1: subcommodity
    subcommodity_lookup = dim_df.filter(col("level") == 1).select(
        col("id").alias("subcommodity_id"),
        col("name").alias("subcommodity")
    )

    # Level 2: subsubcommodity (category)
    category_lookup = dim_df.filter(col("level") == 2).select(
        col("id").alias("subsubcommodity_id"),
        col("name").alias("category")
    )

    # Join enriched parts with dimension lookups
    mapping = enriched_df.select("part_id", "commodity_id", "subcommodity_id", "subsubcommodity_id")

    # Join to get commodity name
    mapping = mapping.join(commodity_lookup, "commodity_id", "left")

    # Join to get subcommodity name
    mapping = mapping.join(subcommodity_lookup, "subcommodity_id", "left")

    # Join to get category name
    mapping = mapping.join(category_lookup, "subsubcommodity_id", "left")

    # Select final columns with fallbacks
    mapping = mapping.select(
        "part_id",
        coalesce(col("commodity"), lit("Unknown")).alias("commodity"),
        coalesce(col("subcommodity"), lit("Unknown")).alias("subcommodity"),
        coalesce(col("category"), lit("Unknown")).alias("category")
    )

    logger.info(f"Created commodity mapping with {mapping.count():,} records")

    return mapping


def aggregate_to_commodity_level(
    trends_df: DataFrame,
    commodity_mapping: DataFrame,
    time_cols: list
) -> DataFrame:
    """
    Aggregate part trends to commodity level.

    Args:
        trends_df: Part-level trends DataFrame
        commodity_mapping: DataFrame with part_id -> commodity/subcommodity/category
        time_cols: Time dimension columns

    Returns:
        Commodity-level trends DataFrame
    """
    # Join trends with commodity mapping
    joined_df = trends_df.join(commodity_mapping, "part_id", "left")

    # Fill nulls for commodity columns
    joined_df = joined_df.fillna({
        "commodity": "Unknown",
        "subcommodity": "Unknown",
        "category": "Unknown"
    })

    # Group columns
    group_cols = ["commodity", "subcommodity", "category"] + time_cols

    # Build aggregation expressions
    agg_exprs = [
        # Stock metrics - average across parts
        avg("avg_stock").alias("avg_stock"),
        spark_min("min_stock").alias("min_stock"),
        spark_max("max_stock").alias("max_stock"),

        # Lead time metrics
        avg("avg_lead_time").alias("avg_lead_time"),
        spark_min("min_lead_time").alias("min_lead_time"),
        spark_max("max_lead_time").alias("max_lead_time"),

        # Count metrics
        spark_sum("seller_count").alias("total_seller_count"),
        countDistinct("part_id").alias("part_count"),
    ]

    # Add price tier aggregations (7 tiers)
    for tier in PRICE_TIERS:
        avg_col = f"avg_price_{tier}"
        min_col = f"min_price_{tier}"
        if avg_col in joined_df.columns:
            agg_exprs.append(avg(avg_col).alias(avg_col))
        if min_col in joined_df.columns:
            agg_exprs.append(spark_min(min_col).alias(min_col))

    # Aggregate to commodity level
    commodity_df = joined_df.groupBy(group_cols).agg(*agg_exprs)

    return commodity_df


def process_granularity(
    spark: SparkSession,
    trends_path: Path,
    commodity_mapping: DataFrame,
    output_path: Path,
    time_cols: list,
    granularity: str
) -> None:
    """
    Process one granularity (weekly or monthly).

    Args:
        spark: SparkSession
        trends_path: Path to part trends data
        commodity_mapping: DataFrame with part_id -> commodity mapping
        output_path: Output path for commodity trends
        time_cols: Time dimension columns
        granularity: 'weekly' or 'monthly'
    """
    logger.info(f"Processing {granularity} commodity aggregation")

    # Check input exists
    if not trends_path.exists():
        logger.warning(f"Trends path does not exist: {trends_path}")
        logger.warning(f"Skipping {granularity} aggregation")
        return

    # Read trends data
    trends_df = read_parquet(spark, trends_path)

    if df_is_empty(trends_df):
        logger.warning(f"No trends data found in {trends_path}")
        return

    trends_count = trends_df.count()
    logger.info(f"Read {trends_count:,} trend records")
    logger.info(f"Trends columns: {trends_df.columns}")

    # Aggregate to commodity level
    commodity_df = aggregate_to_commodity_level(trends_df, commodity_mapping, time_cols)

    # Add metadata
    commodity_df = augment_dataframe(commodity_df)

    output_count = commodity_df.count()
    logger.info(f"Generated {output_count:,} commodity trend records")

    # Write output
    write_with_partition_overwrite(commodity_df, output_path, time_cols, mode="dynamic")
    logger.info(f"Wrote {granularity} commodity trends to {output_path}")


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Silver V2 Commodity Trend Aggregation")
    logger.info("=" * 60)

    start_time = datetime.now()

    try:
        # Create Spark session
        spark = create_spark_session("silver_v2_commodity_trend_aggregation")

        # Load commodity mapping once (used for both weekly and monthly)
        logger.info("Loading commodity mapping...")
        commodity_mapping = load_commodity_mapping(spark)

        if commodity_mapping is None:
            logger.error("Could not load commodity mapping - skipping aggregation")
            return

        # Cache the mapping since it's used twice
        commodity_mapping.cache()

        # Process weekly trends
        process_granularity(
            spark=spark,
            trends_path=SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT,
            commodity_mapping=commodity_mapping,
            output_path=SILVER_V2_COMMODITY_TRENDS_WEEKLY_OUTPUT,
            time_cols=["year", "week_number"],
            granularity="weekly"
        )

        # Process monthly trends
        process_granularity(
            spark=spark,
            trends_path=SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT,
            commodity_mapping=commodity_mapping,
            output_path=SILVER_V2_COMMODITY_TRENDS_MONTHLY_OUTPUT,
            time_cols=["year", "month_number"],
            granularity="monthly"
        )

        # Unpersist cached mapping
        commodity_mapping.unpersist()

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
