"""
Gold V2 Part Load

This job loads the part master table to PostgreSQL.

The part table contains:
- part_id, part_number
- Dimension FKs: grade_id, package_id, manufacturer_id, pl_id
- Commodity hierarchy FKs: commodity_id, subcommodity_id, subsubcommodity_id
- Life cycle info: end_of_life, introduction_year, life_cycle_status
- Metadata: processing_timestamp

Inputs:
- parts_enriched/

Outputs:
- PostgreSQL: {schema}.part
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp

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
log_dir = ensure_directory(LOG_BASE_DIR / "gold_v2_part_load")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "gold_v2_part_load.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("gold_v2_part_load")

# Target table name
PART_TABLE = "part"

# Columns to load (in order)
PART_COLUMNS = [
    "part_id",
    "part_number",
    "commodity_id",
    "subcommodity_id",
    "subsubcommodity_id",
    "grade_id",
    "package_id",
    "pl_id",
    "manufacturer_id",
    "end_of_life",
    "introduction_year",
    "life_cycle_status",
    "processing_timestamp",
]


def prepare_part_data(df: DataFrame) -> DataFrame:
    """
    Prepare part data for PostgreSQL loading.

    Args:
        df: Input DataFrame from parts_enriched

    Returns:
        Prepared DataFrame
    """
    # Select only the columns we need that exist
    existing_cols = [c for c in PART_COLUMNS if c in df.columns]

    # Add processing_timestamp if not present
    if "processing_timestamp" not in df.columns:
        df = df.withColumn("processing_timestamp", current_timestamp())
        existing_cols.append("processing_timestamp")

    return df.select(existing_cols)


def load_part_table(spark: SparkSession) -> int:
    """
    Load part master table to PostgreSQL.

    Args:
        spark: SparkSession

    Returns:
        Number of rows loaded
    """
    input_path = SILVER_PARTS_ENRICHED_OUTPUT

    if not input_path.exists():
        logger.warning(f"Parts enriched data not found: {input_path}")
        return 0

    logger.info(f"Loading part table from {input_path}")

    # Read enriched parts data
    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning("No part data found")
        return 0

    logger.info(f"Parts enriched columns: {df.columns}")

    # Prepare for PostgreSQL
    df = prepare_part_data(df)

    row_count = df.count()
    logger.info(f"Loading {row_count:,} part records")

    # Load to PostgreSQL
    loaded = load_large_dataset(
        df=df,
        table_name=PART_TABLE,
        schema_name=PostgresConfig.SCHEMA,
        use_jdbc_for_small=True
    )

    logger.info(f"Loaded {loaded:,} part records to {PART_TABLE}")
    return loaded


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Gold V2 Part Load")
    logger.info("=" * 60)
    logger.info(f"Target: {PostgresConfig.HOST}:{PostgresConfig.PORT}/{PostgresConfig.DATABASE}")
    logger.info(f"Schema: {PostgresConfig.SCHEMA}")

    start_time = datetime.now()

    try:
        # Create Spark session with JDBC support
        spark = create_spark_session("gold_v2_part_load", include_jdbc=True)

        # Load part table
        loaded = load_part_table(spark)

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
