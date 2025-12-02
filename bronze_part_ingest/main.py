import os
import sys
import logging
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    BRONZE_PART_INGEST_OUTPUT,
    SparkConfig,
    JobSettings,
    ensure_directory,
    LOG_BASE_DIR,
)
from common_utils import ProgressTracker, log_dataframe_stats, repartition_for_large_dataset

# -----------------------------------------------------------------------------
# Logging setup
# -----------------------------------------------------------------------------
LOG_DIR = ensure_directory(LOG_BASE_DIR / "bronze_part_ingest")
LOG_FILE = LOG_DIR / "bronze_part_ingest.log"

logger = logging.getLogger("bronze_part_ingest")
logger.setLevel(logging.INFO)

console_handler = logging.StreamHandler(sys.stdout)
console_formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
console_handler.setFormatter(console_formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler(str(LOG_FILE), encoding="utf-8")
file_handler.setFormatter(console_formatter)
logger.addHandler(file_handler)

sys.stdout.reconfigure(encoding="utf-8")

# -----------------------------------------------------------------------------
# Data augmentation (using DataFrame)
# -----------------------------------------------------------------------------
def augment_data(df, source_system: str, run_id: str = None):
    # Use timezone-aware datetime (fixes deprecation warning)
    current_time = datetime.now(timezone.utc).replace(tzinfo=None)
    processing_date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # Add new columns to the DataFrame
    df = df.withColumn("processing_timestamp", lit(current_time)) \
           .withColumn("processing_date", lit(processing_date_str)) \
           .withColumn("source_system", lit(source_system)) \
           .withColumn("run_id", lit(run_id if run_id else ""))

    return df

# -----------------------------------------------------------------------------
# Main ETL job (DataFrame-based)
# -----------------------------------------------------------------------------
def main():
    spark = None
    try:
        logger.info("[START] Starting Bronze Part Ingest Job...")

        # Initialize progress tracker
        progress = ProgressTracker(logger, log_interval=10000, operation="Bronze Part Ingest")

        current_dir = os.path.dirname(os.path.abspath(__file__))
        input_file_path = os.path.join(current_dir, "S1_lifedata_Profile.csv")
        logger.info(f"[INPUT] Reading CSV file: {input_file_path}")

        # Step 1: Initialize Spark session
        spark_builder = SparkSession.builder \
            .appName("Bronze Part Ingest") \
            .master(SparkConfig.MASTER)

        # Apply common Spark configs from centralized config
        for key, value in SparkConfig.get_common_config().items():
            spark_builder = spark_builder.config(key, value)

        # Suppress verbose Spark logging
        spark_builder = spark_builder.config("spark.ui.showConsoleProgress", "false")

        spark = spark_builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

        # Step 2: Read CSV
        logger.info("[LOAD] Reading CSV data...")
        raw_df = spark.read.option("header", "true").csv(input_file_path, inferSchema=True)

        # Log initial stats
        log_dataframe_stats(raw_df, logger, "Input CSV")
        input_count = progress.log_dataframe_count(raw_df, "Input rows")

        # Step 3: Rename columns
        logger.info("[TRANSFORM] Renaming columns...")
        raw_df = raw_df.toDF(
            "part_id", "z2_part_number", "z2_manufacturer", "category", "sub_cat_0",
            "sub_cat_1", "pl_name", "part_grade", "normalized_package_name", "tags",
            "total_stock", "min_lead_time", "max_lead_time", "min_price", "max_price",
            "min_order_qty", "country_of_origin", "end_of_life", "introduction_date",
            "life_cycle_status"
        )

        # Step 4: Drop unnecessary columns (if any)
        columns_to_drop = [f"col{i}" for i in range(20, 41)]
        existing_columns_to_drop = [col for col in columns_to_drop if col in raw_df.columns]

        if existing_columns_to_drop:
            logger.info(f"[TRANSFORM] Dropping {len(existing_columns_to_drop)} unnecessary columns")
            raw_df = raw_df.drop(*existing_columns_to_drop)

        # Step 5: Data augmentation
        logger.info("[TRANSFORM] Adding metadata columns...")
        raw_df = augment_data(raw_df, source_system=JobSettings.SOURCE_SYSTEM)

        # Step 6: Repartition for optimal write performance
        logger.info("[OPTIMIZE] Repartitioning for write performance...")
        raw_df = repartition_for_large_dataset(raw_df)
        log_dataframe_stats(raw_df, logger, "After repartitioning")

        # Step 7: Write the data
        output_dir = ensure_directory(BRONZE_PART_INGEST_OUTPUT)
        logger.info(f"[WRITE] Writing {input_count:,} rows to Parquet: {output_dir}")

        raw_df.write \
            .mode("overwrite") \
            .format("parquet") \
            .save(str(output_dir))

        elapsed = (datetime.now() - progress.start_time).total_seconds()
        rate = input_count / elapsed if elapsed > 0 else 0
        logger.info(f"[COMPLETE] Successfully wrote {input_count:,} rows in {elapsed:.1f}s ({rate:.0f} rows/sec)")
        logger.info(f"[OUTPUT] Data saved to: {output_dir}")

    except Exception as error:
        logger.exception(f"[ERROR] Job failed: {error}")
        raise
    finally:
        if spark:
            spark.stop()
            logger.info("[CLEANUP] Spark session stopped")


if __name__ == "__main__":
    main()
