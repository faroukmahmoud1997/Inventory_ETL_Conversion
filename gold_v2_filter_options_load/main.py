"""
Gold V2 Filter Options Load

This job creates pre-computed filter combinations for the UI:
- commodity_id, subcommodity_id, subsubcommodity_id
- pl_id, manufacturer_id, grade_id, package_id
- product_count

Inputs:
- parts_enriched/

Outputs:
- PostgreSQL: {schema}.filter_options
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, current_timestamp

from config import (
    SILVER_PARTS_ENRICHED_OUTPUT,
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
log_dir = ensure_directory(LOG_BASE_DIR / "gold_v2_filter_options_load")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "gold_v2_filter_options_load.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("gold_v2_filter_options_load")

# Target table name
FILTER_OPTIONS_TABLE = "filter_options"


def create_filter_options(spark: SparkSession) -> int:
    """
    Create filter options from enriched parts.

    Groups parts by dimension combinations and counts products in each.

    Returns:
        Number of rows loaded
    """
    input_path = SILVER_PARTS_ENRICHED_OUTPUT

    if not input_path.exists():
        logger.warning(f"Parts enriched data not found: {input_path}")
        return 0

    logger.info(f"Creating filter options from {input_path}")

    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No parts data found")
        return 0

    # Group columns for filter combinations
    group_cols = [
        "commodity_id",
        "subcommodity_id",
        "subsubcommodity_id",
        "pl_id",
        "manufacturer_id",
        "grade_id",
        "package_id",
    ]

    # Filter to only columns that exist
    existing_group_cols = [c for c in group_cols if c in df.columns]

    if not existing_group_cols:
        logger.warning("No dimension columns found for filter options")
        return 0

    logger.info(f"Grouping by: {existing_group_cols}")

    # Create filter options by grouping and counting
    filter_options = df.groupBy(existing_group_cols).agg(
        count("part_id").alias("product_count")
    )

    # Add processing timestamp
    filter_options = filter_options.withColumn("processing_timestamp", current_timestamp())

    row_count = filter_options.count()
    logger.info(f"Created {row_count:,} filter option combinations")

    # Load to PostgreSQL
    loaded = load_large_dataset(
        df=filter_options,
        table_name=FILTER_OPTIONS_TABLE,
        schema_name=PostgresConfig.SCHEMA,
        use_jdbc_for_small=True
    )

    logger.info(f"Loaded {loaded:,} filter options to {FILTER_OPTIONS_TABLE}")
    return loaded


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Gold V2 Filter Options Load")
    logger.info("=" * 60)
    logger.info(f"Target: {PostgresConfig.HOST}:{PostgresConfig.PORT}/{PostgresConfig.DATABASE}")
    logger.info(f"Schema: {PostgresConfig.SCHEMA}")

    start_time = datetime.now()

    try:
        spark = create_spark_session("gold_v2_filter_options_load", include_jdbc=True)

        loaded = create_filter_options(spark)

        elapsed = (datetime.now() - start_time).total_seconds()
        logger.info(f"Total loaded: {loaded:,} records")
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
