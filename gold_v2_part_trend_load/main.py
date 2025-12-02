"""
Gold V2 Part Trend Load

This job loads V2 part trends (weekly and monthly) to PostgreSQL with complete schema.

Features:
- Adds id (UUID) column
- Joins with parts_enriched to get dimension FKs
- Converts year+week_number to week DATE column
- Includes all 7 price tier columns
- Configurable retention (disabled when WEEKLY_RETENTION_WEEKS < 0)

Inputs:
- silver_v2_part_trends_weekly/
- silver_v2_part_trends_monthly/
- parts_enriched/ (for dimension FKs)

Outputs:
- PostgreSQL: {schema}.part_trends_weekly
- PostgreSQL: {schema}.part_trends_monthly
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, expr, lit, coalesce

from config import (
    SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT,
    SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT,
    SILVER_PARTS_ENRICHED_OUTPUT,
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
log_dir = ensure_directory(LOG_BASE_DIR / "gold_v2_part_trend_load")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "gold_v2_part_trend_load.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("gold_v2_part_trend_load")

# Target table names
WEEKLY_TABLE = "part_trends_weekly"
MONTHLY_TABLE = "part_trends_monthly"

# Price tier columns (7 tiers)
PRICE_TIERS = ["1", "10", "100", "1000", "10000", "100000", "1000000"]

# Dimension FK columns from parts_enriched
DIMENSION_FK_COLS = [
    "commodity_id",
    "subcommodity_id",
    "subsubcommodity_id",
    "grade_id",
    "package_id",
    "pl_id",
    "manufacturer_id",
]


def load_parts_enriched(spark: SparkSession) -> DataFrame:
    """
    Load parts_enriched for dimension FK lookup.

    Returns:
        DataFrame with part_id and dimension FKs
    """
    if not SILVER_PARTS_ENRICHED_OUTPUT.exists():
        logger.warning(f"Parts enriched not found: {SILVER_PARTS_ENRICHED_OUTPUT}")
        return None

    df = read_parquet(spark, SILVER_PARTS_ENRICHED_OUTPUT)

    if df_is_empty(df):
        logger.warning("No parts enriched data found")
        return None

    # Select only the columns we need
    cols_to_select = ["part_id"] + [c for c in DIMENSION_FK_COLS if c in df.columns]
    return df.select(cols_to_select).dropDuplicates(["part_id"])


def prepare_weekly_trends(df: DataFrame, parts_enriched: DataFrame) -> DataFrame:
    """
    Prepare weekly trends for PostgreSQL with correct schema.

    Adds:
    - id (UUID)
    - week DATE (from year + week_number)
    - Dimension FKs (from parts_enriched join)
    - All price tier columns

    Args:
        df: Trend DataFrame
        parts_enriched: Parts with dimension FKs

    Returns:
        Prepared DataFrame
    """
    # Add UUID for id column
    df = df.withColumn("id", expr("uuid()"))

    # Convert year + week_number to week DATE (first day of ISO week)
    # ISO week starts on Monday; we use date_from_iso_week for proper calculation
    df = df.withColumn(
        "week",
        expr("date_add(to_date(concat(year, '-01-04')), (week_number - 1) * 7 - dayofweek(to_date(concat(year, '-01-04'))) + 2)")
    )

    # Join with parts_enriched to get dimension FKs
    if parts_enriched is not None:
        # Prefix the dimension columns to avoid collision
        for fk_col in DIMENSION_FK_COLS:
            if fk_col in parts_enriched.columns:
                parts_enriched = parts_enriched.withColumnRenamed(fk_col, f"_enriched_{fk_col}")

        df = df.join(
            parts_enriched,
            on="part_id",
            how="left"
        )

        # Move enriched columns back
        for fk_col in DIMENSION_FK_COLS:
            enriched_col = f"_enriched_{fk_col}"
            if enriched_col in df.columns:
                df = df.withColumn(fk_col, col(enriched_col)).drop(enriched_col)

    return df


def prepare_monthly_trends(df: DataFrame, parts_enriched: DataFrame) -> DataFrame:
    """
    Prepare monthly trends for PostgreSQL with correct schema.

    Adds:
    - id (UUID)
    - month DATE (from year + month_number)
    - Dimension FKs (from parts_enriched join)
    - All price tier columns

    Args:
        df: Trend DataFrame
        parts_enriched: Parts with dimension FKs

    Returns:
        Prepared DataFrame
    """
    # Add UUID for id column
    df = df.withColumn("id", expr("uuid()"))

    # Convert year + month_number to month DATE (first day of month)
    df = df.withColumn(
        "month",
        expr("to_date(concat(year, '-', lpad(month_number, 2, '0'), '-01'))")
    )

    # Join with parts_enriched to get dimension FKs
    if parts_enriched is not None:
        # Prefix the dimension columns to avoid collision
        for fk_col in DIMENSION_FK_COLS:
            if fk_col in parts_enriched.columns:
                parts_enriched = parts_enriched.withColumnRenamed(fk_col, f"_enriched_{fk_col}")

        df = df.join(
            parts_enriched,
            on="part_id",
            how="left"
        )

        # Move enriched columns back
        for fk_col in DIMENSION_FK_COLS:
            enriched_col = f"_enriched_{fk_col}"
            if enriched_col in df.columns:
                df = df.withColumn(fk_col, col(enriched_col)).drop(enriched_col)

    return df


def select_output_columns(df: DataFrame, granularity: str) -> DataFrame:
    """
    Select and order columns for PostgreSQL output.

    Args:
        df: Prepared DataFrame
        granularity: 'weekly' or 'monthly'

    Returns:
        DataFrame with selected columns
    """
    # Base columns
    output_cols = ["id", "part_id"]

    # Dimension FKs
    for fk_col in DIMENSION_FK_COLS:
        if fk_col in df.columns:
            output_cols.append(fk_col)

    # Seller count
    if "seller_count" in df.columns:
        output_cols.append("seller_count")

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

    # Metadata
    if "processing_timestamp" in df.columns:
        output_cols.append("processing_timestamp")

    # Select only existing columns
    existing_cols = [c for c in output_cols if c in df.columns]
    return df.select(existing_cols)


def load_weekly_trends(spark: SparkSession, parts_enriched: DataFrame) -> int:
    """
    Load weekly part trends to PostgreSQL.

    Args:
        spark: SparkSession
        parts_enriched: Parts with dimension FKs

    Returns:
        Number of rows loaded
    """
    input_path = SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT

    if not input_path.exists():
        logger.warning(f"Weekly trends not found: {input_path}")
        return 0

    logger.info(f"Loading weekly trends from {input_path}")

    # Read data
    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No weekly trend data found")
        return 0

    logger.info(f"Weekly trends columns: {df.columns}")

    # Prepare with new schema
    df = prepare_weekly_trends(df, parts_enriched)

    # Select output columns
    df = select_output_columns(df, "weekly")

    row_count = df.count()
    logger.info(f"Loading {row_count:,} weekly trend records with schema: {df.columns}")

    # Load using optimal strategy (JDBC or CSV+COPY)
    if V2PipelineConfig.USE_CSV_COPY_LOADING:
        loaded = load_large_dataset(
            df=df,
            table_name=WEEKLY_TABLE,
            schema_name=PostgresConfig.SCHEMA,
            use_jdbc_for_small=True
        )
    else:
        # Force JDBC
        jdbc_url = get_postgres_jdbc_url()
        properties = get_postgres_jdbc_properties()
        full_table = f'"{PostgresConfig.SCHEMA}"."{WEEKLY_TABLE}"'

        df.write.mode("overwrite").jdbc(jdbc_url, full_table, properties=properties)
        loaded = row_count

    logger.info(f"Loaded {loaded:,} weekly trend records to {WEEKLY_TABLE}")

    # Apply retention policy only if enabled (WEEKLY_RETENTION_WEEKS > 0)
    if PostgresLoadConfig.WEEKLY_RETENTION_WEEKS > 0:
        deleted = apply_retention_policy(
            table_name=WEEKLY_TABLE,
            schema_name=PostgresConfig.SCHEMA,
            retention_weeks=PostgresLoadConfig.WEEKLY_RETENTION_WEEKS,
            date_col="week"
        )
        if deleted > 0:
            logger.info(f"Retention: Deleted {deleted:,} old weekly records")
    else:
        logger.info(f"Retention disabled (WEEKLY_RETENTION_WEEKS={PostgresLoadConfig.WEEKLY_RETENTION_WEEKS})")

    return loaded


def load_monthly_trends(spark: SparkSession, parts_enriched: DataFrame) -> int:
    """
    Load monthly part trends to PostgreSQL.

    Args:
        spark: SparkSession
        parts_enriched: Parts with dimension FKs

    Returns:
        Number of rows loaded
    """
    input_path = SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT

    if not input_path.exists():
        logger.warning(f"Monthly trends not found: {input_path}")
        return 0

    logger.info(f"Loading monthly trends from {input_path}")

    # Read data
    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No monthly trend data found")
        return 0

    logger.info(f"Monthly trends columns: {df.columns}")

    # Prepare with new schema
    df = prepare_monthly_trends(df, parts_enriched)

    # Select output columns
    df = select_output_columns(df, "monthly")

    row_count = df.count()
    logger.info(f"Loading {row_count:,} monthly trend records with schema: {df.columns}")

    # Load using optimal strategy
    if V2PipelineConfig.USE_CSV_COPY_LOADING:
        loaded = load_large_dataset(
            df=df,
            table_name=MONTHLY_TABLE,
            schema_name=PostgresConfig.SCHEMA,
            use_jdbc_for_small=True
        )
    else:
        # Force JDBC
        jdbc_url = get_postgres_jdbc_url()
        properties = get_postgres_jdbc_properties()
        full_table = f'"{PostgresConfig.SCHEMA}"."{MONTHLY_TABLE}"'

        df.write.mode("overwrite").jdbc(jdbc_url, full_table, properties=properties)
        loaded = row_count

    logger.info(f"Loaded {loaded:,} monthly trend records to {MONTHLY_TABLE}")

    return loaded


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Gold V2 Part Trend Load")
    logger.info("=" * 60)
    logger.info(f"Target: {PostgresConfig.HOST}:{PostgresConfig.PORT}/{PostgresConfig.DATABASE}")
    logger.info(f"Schema: {PostgresConfig.SCHEMA}")
    logger.info(f"CSV/COPY enabled: {V2PipelineConfig.USE_CSV_COPY_LOADING}")
    logger.info(f"Retention: {PostgresLoadConfig.WEEKLY_RETENTION_WEEKS} weeks (disabled if <= 0)")

    start_time = datetime.now()

    try:
        # Create Spark session with JDBC support
        spark = create_spark_session("gold_v2_part_trend_load", include_jdbc=True)

        # Load parts_enriched for dimension FK lookup
        logger.info("Loading parts_enriched for dimension FK lookup...")
        parts_enriched = load_parts_enriched(spark)
        if parts_enriched is not None:
            logger.info(f"Loaded parts_enriched with {parts_enriched.count():,} parts")
        else:
            logger.warning("Parts enriched not available - dimension FKs will be null")

        # Load weekly trends
        weekly_loaded = load_weekly_trends(spark, parts_enriched)

        # Load monthly trends
        monthly_loaded = load_monthly_trends(spark, parts_enriched)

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
