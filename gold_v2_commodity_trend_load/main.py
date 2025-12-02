"""
Gold V2 Commodity Trend Load

This job loads V2 commodity trends (weekly and monthly) to PostgreSQL with correct schema.

Features:
- Adds id (UUID) column
- Converts commodity/subcommodity/category names to IDs by joining with dim_commodity
- Converts year+week_number to week DATE column
- Includes all 7 price tier columns
- Configurable retention (disabled when WEEKLY_RETENTION_WEEKS <= 0)

Inputs:
- silver_v2_commodity_trends_weekly/
- silver_v2_commodity_trends_monthly/
- silver_part_dimensions/dim_commodity/ (for ID lookup)

Outputs:
- PostgreSQL: {schema}.commodity_trends_weekly
- PostgreSQL: {schema}.commodity_trends_monthly
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, expr, lit

from config import (
    SILVER_V2_COMMODITY_TRENDS_WEEKLY_OUTPUT,
    SILVER_V2_COMMODITY_TRENDS_MONTHLY_OUTPUT,
    SILVER_PART_DIMENSIONS_OUTPUT,
    LOG_BASE_DIR,
    PostgresConfig,
    PostgresLoadConfig,
    V2PipelineConfig,
    ensure_directory,
)
from common_utils import (
    create_spark_session,
    read_parquet,
    df_is_empty,
    get_postgres_jdbc_url,
    get_postgres_jdbc_properties,
)
from shared.postgres_copy_utils import (
    load_large_dataset,
    apply_retention_policy,
)

# Configure logging
log_dir = ensure_directory(LOG_BASE_DIR / "gold_v2_commodity_trend_load")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "gold_v2_commodity_trend_load.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("gold_v2_commodity_trend_load")

# Target table names
WEEKLY_TABLE = "commodity_trends_weekly"
MONTHLY_TABLE = "commodity_trends_monthly"

# Price tier columns (7 tiers)
PRICE_TIERS = ["1", "10", "100", "1000", "10000", "100000", "1000000"]


def load_commodity_dimension(spark: SparkSession) -> dict:
    """
    Load commodity dimension for ID lookup.

    Returns:
        Dict with DataFrames for each level: {0: commodity_lookup, 1: subcommodity_lookup, 2: category_lookup}
    """
    dim_path = SILVER_PART_DIMENSIONS_OUTPUT / "dim_commodity"

    if not dim_path.exists():
        logger.warning(f"Commodity dimension not found: {dim_path}")
        return None

    dim_df = read_parquet(spark, dim_path)

    if df_is_empty(dim_df):
        logger.warning("No commodity dimension data found")
        return None

    logger.info(f"Loaded {dim_df.count():,} commodity dimension records")

    # Create separate lookups for each level
    lookups = {}

    # Level 0: commodity
    lookups[0] = dim_df.filter(col("level") == 0).select(
        col("id").alias("commodity_id"),
        col("name").alias("commodity")
    )

    # Level 1: subcommodity
    lookups[1] = dim_df.filter(col("level") == 1).select(
        col("id").alias("subcommodity_id"),
        col("name").alias("subcommodity")
    )

    # Level 2: subsubcommodity (category)
    lookups[2] = dim_df.filter(col("level") == 2).select(
        col("id").alias("subsubcommodity_id"),
        col("name").alias("category")
    )

    return lookups


def prepare_weekly_trends(df: DataFrame, commodity_lookups: dict) -> DataFrame:
    """
    Prepare weekly commodity trends for PostgreSQL.

    Converts names to IDs, adds UUID and week DATE.
    """
    # Add UUID for id column
    df = df.withColumn("id", expr("uuid()"))

    # Convert year + week_number to week DATE
    df = df.withColumn(
        "week",
        expr("date_add(to_date(concat(year, '-01-04')), (week_number - 1) * 7 - dayofweek(to_date(concat(year, '-01-04'))) + 2)")
    )

    # Join with commodity dimension lookups to get IDs
    if commodity_lookups is not None:
        # Level 0: commodity -> commodity_id
        if 0 in commodity_lookups:
            df = df.join(commodity_lookups[0], on="commodity", how="left")

        # Level 1: subcommodity -> subcommodity_id
        if 1 in commodity_lookups:
            df = df.join(commodity_lookups[1], on="subcommodity", how="left")

        # Level 2: category -> subsubcommodity_id
        if 2 in commodity_lookups:
            df = df.join(commodity_lookups[2], on="category", how="left")

    return df


def prepare_monthly_trends(df: DataFrame, commodity_lookups: dict) -> DataFrame:
    """
    Prepare monthly commodity trends for PostgreSQL.

    Converts names to IDs, adds UUID and month DATE.
    """
    # Add UUID for id column
    df = df.withColumn("id", expr("uuid()"))

    # Convert year + month_number to month DATE
    df = df.withColumn(
        "month",
        expr("to_date(concat(year, '-', lpad(month_number, 2, '0'), '-01'))")
    )

    # Join with commodity dimension lookups to get IDs
    if commodity_lookups is not None:
        # Level 0: commodity -> commodity_id
        if 0 in commodity_lookups:
            df = df.join(commodity_lookups[0], on="commodity", how="left")

        # Level 1: subcommodity -> subcommodity_id
        if 1 in commodity_lookups:
            df = df.join(commodity_lookups[1], on="subcommodity", how="left")

        # Level 2: category -> subsubcommodity_id
        if 2 in commodity_lookups:
            df = df.join(commodity_lookups[2], on="category", how="left")

    return df


def select_output_columns(df: DataFrame, granularity: str) -> DataFrame:
    """
    Select and order columns for PostgreSQL output.
    """
    # Base columns
    output_cols = ["id"]

    # Commodity IDs (use IDs instead of names)
    for id_col in ["commodity_id", "subcommodity_id", "subsubcommodity_id"]:
        if id_col in df.columns:
            output_cols.append(id_col)

    # Time column
    if granularity == "weekly":
        output_cols.append("week")
    else:
        output_cols.append("month")

    # Price tier columns
    for tier in PRICE_TIERS:
        avg_col = f"avg_price_{tier}"
        min_col = f"min_price_{tier}"
        if avg_col in df.columns:
            output_cols.append(avg_col)
        if min_col in df.columns:
            output_cols.append(min_col)

    # Stock/Lead time columns
    for col_name in ["avg_stock", "min_stock", "max_stock", "avg_lead_time", "min_lead_time", "max_lead_time"]:
        if col_name in df.columns:
            output_cols.append(col_name)

    # Count columns
    for col_name in ["total_seller_count", "part_count"]:
        if col_name in df.columns:
            output_cols.append(col_name)

    # Metadata
    if "processing_timestamp" in df.columns:
        output_cols.append("processing_timestamp")

    # Select only existing columns
    existing_cols = [c for c in output_cols if c in df.columns]
    return df.select(existing_cols)


def load_weekly_trends(spark: SparkSession, commodity_lookups: dict) -> int:
    """
    Load weekly commodity trends to PostgreSQL.
    """
    input_path = SILVER_V2_COMMODITY_TRENDS_WEEKLY_OUTPUT

    if not input_path.exists():
        logger.warning(f"Weekly commodity trends not found: {input_path}")
        return 0

    logger.info(f"Loading weekly commodity trends from {input_path}")

    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No weekly commodity trend data found")
        return 0

    logger.info(f"Weekly commodity trends columns: {df.columns}")

    # Prepare with new schema
    df = prepare_weekly_trends(df, commodity_lookups)

    # Select output columns
    df = select_output_columns(df, "weekly")

    row_count = df.count()
    logger.info(f"Loading {row_count:,} weekly commodity trend records with schema: {df.columns}")

    # Load using optimal strategy
    if V2PipelineConfig.USE_CSV_COPY_LOADING:
        loaded = load_large_dataset(
            df=df,
            table_name=WEEKLY_TABLE,
            schema_name=PostgresConfig.SCHEMA,
            use_jdbc_for_small=True
        )
    else:
        jdbc_url = get_postgres_jdbc_url()
        properties = get_postgres_jdbc_properties()
        full_table = f'"{PostgresConfig.SCHEMA}"."{WEEKLY_TABLE}"'

        df.write.mode("overwrite").jdbc(jdbc_url, full_table, properties=properties)
        loaded = row_count

    logger.info(f"Loaded {loaded:,} weekly commodity trend records to {WEEKLY_TABLE}")

    # Apply retention policy only if enabled
    if PostgresLoadConfig.WEEKLY_RETENTION_WEEKS > 0:
        deleted = apply_retention_policy(
            table_name=WEEKLY_TABLE,
            schema_name=PostgresConfig.SCHEMA,
            retention_weeks=PostgresLoadConfig.WEEKLY_RETENTION_WEEKS
        )
        if deleted > 0:
            logger.info(f"Retention: Deleted {deleted:,} old weekly records")
    else:
        logger.info(f"Retention disabled (WEEKLY_RETENTION_WEEKS={PostgresLoadConfig.WEEKLY_RETENTION_WEEKS})")

    return loaded


def load_monthly_trends(spark: SparkSession, commodity_lookups: dict) -> int:
    """
    Load monthly commodity trends to PostgreSQL.
    """
    input_path = SILVER_V2_COMMODITY_TRENDS_MONTHLY_OUTPUT

    if not input_path.exists():
        logger.warning(f"Monthly commodity trends not found: {input_path}")
        return 0

    logger.info(f"Loading monthly commodity trends from {input_path}")

    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No monthly commodity trend data found")
        return 0

    logger.info(f"Monthly commodity trends columns: {df.columns}")

    # Prepare with new schema
    df = prepare_monthly_trends(df, commodity_lookups)

    # Select output columns
    df = select_output_columns(df, "monthly")

    row_count = df.count()
    logger.info(f"Loading {row_count:,} monthly commodity trend records with schema: {df.columns}")

    # Load using optimal strategy
    if V2PipelineConfig.USE_CSV_COPY_LOADING:
        loaded = load_large_dataset(
            df=df,
            table_name=MONTHLY_TABLE,
            schema_name=PostgresConfig.SCHEMA,
            use_jdbc_for_small=True
        )
    else:
        jdbc_url = get_postgres_jdbc_url()
        properties = get_postgres_jdbc_properties()
        full_table = f'"{PostgresConfig.SCHEMA}"."{MONTHLY_TABLE}"'

        df.write.mode("overwrite").jdbc(jdbc_url, full_table, properties=properties)
        loaded = row_count

    logger.info(f"Loaded {loaded:,} monthly commodity trend records to {MONTHLY_TABLE}")

    return loaded


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Gold V2 Commodity Trend Load")
    logger.info("=" * 60)
    logger.info(f"Target: {PostgresConfig.HOST}:{PostgresConfig.PORT}/{PostgresConfig.DATABASE}")
    logger.info(f"Schema: {PostgresConfig.SCHEMA}")
    logger.info(f"Retention: {PostgresLoadConfig.WEEKLY_RETENTION_WEEKS} weeks (disabled if <= 0)")

    start_time = datetime.now()

    try:
        spark = create_spark_session("gold_v2_commodity_trend_load", include_jdbc=True)

        # Load commodity dimension for ID lookup
        logger.info("Loading commodity dimension for ID lookup...")
        commodity_lookups = load_commodity_dimension(spark)
        if commodity_lookups is None:
            logger.warning("Commodity dimension not available - using NULL IDs")

        # Load weekly trends
        weekly_loaded = load_weekly_trends(spark, commodity_lookups)

        # Load monthly trends
        monthly_loaded = load_monthly_trends(spark, commodity_lookups)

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
