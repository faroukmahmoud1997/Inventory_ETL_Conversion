"""
Gold V2 Dimension Load

This job loads dimension tables to PostgreSQL:
- dim_grade (id, name)
- dim_package (id, name)
- dim_manufacturer (id, name)
- dim_pl (id, name)
- dim_commodity (id, name, level, parent_id)

Inputs:
- silver_part_dimensions/dim_grade/
- silver_part_dimensions/dim_package/
- silver_part_dimensions/dim_manufacturer/
- silver_part_dimensions/dim_pl/
- silver_part_dimensions/dim_commodity/

Outputs:
- PostgreSQL: {schema}.dim_grade
- PostgreSQL: {schema}.dim_package
- PostgreSQL: {schema}.dim_manufacturer
- PostgreSQL: {schema}.dim_pl
- PostgreSQL: {schema}.dim_commodity
"""

import sys
import logging
from pathlib import Path
from datetime import datetime

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

from config import (
    SILVER_PART_DIMENSIONS_OUTPUT,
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
log_dir = ensure_directory(LOG_BASE_DIR / "gold_v2_dimension_load")
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_dir / "gold_v2_dimension_load.log", encoding='utf-8')
    ]
)
logger = logging.getLogger("gold_v2_dimension_load")

# Dimension tables configuration
DIMENSION_TABLES = {
    "dim_grade": {
        "source_dir": "dim_grade",
        "columns": ["id", "name", "processing_timestamp"],
    },
    "dim_package": {
        "source_dir": "dim_package",
        "columns": ["id", "name", "processing_timestamp"],
    },
    "dim_manufacturer": {
        "source_dir": "dim_manufacturer",
        "columns": ["id", "name", "processing_timestamp"],
    },
    "dim_pl": {
        "source_dir": "dim_pl",
        "columns": ["id", "name", "processing_timestamp"],
    },
    "dim_commodity": {
        "source_dir": "dim_commodity",
        "columns": ["id", "name", "level", "parent_id", "processing_timestamp"],
    },
}


def load_dimension_table(
    spark: SparkSession,
    table_name: str,
    config: dict
) -> int:
    """
    Load a dimension table to PostgreSQL.

    Args:
        spark: SparkSession
        table_name: Target table name
        config: Dimension table configuration

    Returns:
        Number of rows loaded
    """
    source_dir = config["source_dir"]
    columns = config["columns"]

    input_path = SILVER_PART_DIMENSIONS_OUTPUT / source_dir

    if not input_path.exists():
        logger.warning(f"Dimension data not found: {input_path}")
        return 0

    logger.info(f"Loading {table_name} from {input_path}")

    # Read dimension data
    df = read_parquet(spark, input_path)

    if df_is_empty(df):
        logger.warning(f"No data found for {table_name}")
        return 0

    # Select only the required columns that exist
    existing_cols = [c for c in columns if c in df.columns]
    df = df.select(existing_cols)

    row_count = df.count()
    logger.info(f"Loading {row_count:,} records to {table_name}")

    # Load to PostgreSQL
    loaded = load_large_dataset(
        df=df,
        table_name=table_name,
        schema_name=PostgresConfig.SCHEMA,
        use_jdbc_for_small=True
    )

    logger.info(f"Loaded {loaded:,} records to {table_name}")
    return loaded


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Starting Gold V2 Dimension Load")
    logger.info("=" * 60)
    logger.info(f"Target: {PostgresConfig.HOST}:{PostgresConfig.PORT}/{PostgresConfig.DATABASE}")
    logger.info(f"Schema: {PostgresConfig.SCHEMA}")

    start_time = datetime.now()
    total_loaded = 0

    try:
        # Create Spark session with JDBC support
        spark = create_spark_session("gold_v2_dimension_load", include_jdbc=True)

        # Load each dimension table
        for table_name, config in DIMENSION_TABLES.items():
            loaded = load_dimension_table(spark, table_name, config)
            total_loaded += loaded

        elapsed = (datetime.now() - start_time).total_seconds()
        logger.info(f"Total loaded: {total_loaded:,} records across {len(DIMENSION_TABLES)} tables")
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
