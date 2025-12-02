import os
import sys
import logging
from datetime import datetime, timezone
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, year, month
from pyspark.sql import DataFrame

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    BRONZE_PART_PRICE_EVENTS_INGEST_OUTPUT,
    SparkConfig,
    JobSettings,
    ensure_directory,
    LOG_BASE_DIR,
)
from common_utils import ProgressTracker, log_dataframe_stats, repartition_for_large_dataset

# -----------------------------------------------------------------------------
# Logging setup
# -----------------------------------------------------------------------------
LOG_DIR = ensure_directory(LOG_BASE_DIR / "bronze_part_price_events_ingest")
LOG_FILE = LOG_DIR / "bronze_part_price_events_ingest.log"

logger = logging.getLogger("bronze_part_price_events_ingest")
logger.setLevel(logging.INFO)

console_handler = logging.StreamHandler()
console_formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
console_handler.setFormatter(console_formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler(str(LOG_FILE), encoding="utf-8")
file_handler.setFormatter(console_formatter)
logger.addHandler(file_handler)


# -----------------------------------------------------------------------------
# Data augmentation (using DataFrame)
# -----------------------------------------------------------------------------
def augment_data(df: DataFrame, source_system: str, run_id: str = None) -> DataFrame:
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
# Normalize column names (to match your schema)
# -----------------------------------------------------------------------------
def normalize_column_names(df: DataFrame) -> DataFrame:
    column_mapping = {
        "partid": "part_id",
        "partnumber": "part_number",
        "plname": "pl_name",
        "sellerid": "seller_id",
        "Sellerid": "seller_id",
        "SKU": "sku",
        "sellername": "seller_name",
        "LeadTime": "lead_time",
        "Stock": "stock",
        "Price1": "price_1",
        "Price10": "price_10",
        "Price100": "price_100",
        "Price1000": "price_1000",
        "Price10000": "price_10000",
        "Price100000": "price_100000",
        "Price1000000": "price_1000000",
        "price1000000": "price_1000000",
        "LastCheckedDate": "last_checked_date",
    }

    for old_name, new_name in column_mapping.items():
        if old_name in df.columns:
            df = df.withColumnRenamed(old_name, new_name)

    return df


# -----------------------------------------------------------------------------
# Main ETL job (DataFrame-based)
# -----------------------------------------------------------------------------
def main():
    spark = None
    try:
        logger.info("[START] Starting bronze_part_price_events_ingest Job...")

        # Initialize progress tracker (higher interval for large datasets)
        progress = ProgressTracker(logger, log_interval=50000, operation="Bronze Price Events Ingest")

        # --- Step 1: Detect paths dynamically ---
        current_dir = os.path.dirname(os.path.abspath(__file__))
        jobs_root = os.path.abspath(os.path.join(current_dir, os.pardir))
        logger.info(f"[PATH] Root Jobs path detected: {jobs_root}")

        # Path to input CSV (inside this job folder)
        input_file_path = os.path.join(current_dir, "S1_life_data.csv")

        if not os.path.exists(input_file_path):
            raise FileNotFoundError(f"[ERROR] CSV file not found at: {input_file_path}")

        # --- Step 2: Initialize Spark session ---
        spark_builder = SparkSession.builder \
            .appName("bronze_part_price_events_ingest") \
            .master(SparkConfig.MASTER)

        # Apply common Spark configs from centralized config
        for key, value in SparkConfig.get_common_config().items():
            spark_builder = spark_builder.config(key, value)

        # Suppress verbose Spark logging
        spark_builder = spark_builder.config("spark.ui.showConsoleProgress", "false")

        spark = spark_builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

        # --- Step 3: Read input CSV as DataFrame ---
        logger.info("[LOAD] Reading CSV data...")
        raw_df = spark.read.option("header", "true").csv(input_file_path, inferSchema=True)

        # Log initial stats (without counting yet)
        log_dataframe_stats(raw_df, logger, "Input CSV")

        # Check for empty data
        if raw_df.limit(1).count() == 0:
            logger.warning("[WARNING] No data found in the input file.")
            return

        # Now count for progress tracking
        input_count = progress.log_dataframe_count(raw_df, "Input rows")

        # --- Step 4: Normalize column names ---
        logger.info("[TRANSFORM] Normalizing column names...")
        normalized_df = normalize_column_names(raw_df)

        # --- Step 5: Convert 'last_checked_date' to timestamp and extract year/month ---
        logger.info("[TRANSFORM] Converting dates and extracting partitions...")
        normalized_df = normalized_df.withColumn("last_checked_ts",
                                                 (col("last_checked_date").cast("timestamp")).alias("last_checked_ts"))

        # Extract year and month for partitioning
        normalized_df = normalized_df.withColumn("year", year("last_checked_ts")) \
            .withColumn("month", month("last_checked_ts"))

        # --- Step 6: Add metadata and augment ---
        logger.info("[TRANSFORM] Adding metadata columns...")
        normalized_df = normalized_df.withColumn("source_file_path", lit(input_file_path))
        augmented_df = augment_data(normalized_df, source_system=JobSettings.SOURCE_SYSTEM)

        # --- Step 7: Repartition for optimal write performance ---
        logger.info("[OPTIMIZE] Repartitioning for write performance...")
        augmented_df = repartition_for_large_dataset(augmented_df)
        log_dataframe_stats(augmented_df, logger, "After repartitioning")

        # --- Step 8: Prepare output folder path from centralized config ---
        output_dir = str(ensure_directory(BRONZE_PART_PRICE_EVENTS_INGEST_OUTPUT))
        logger.info(f"[WRITE] Writing {input_count:,} rows to Parquet with year/month partitioning: {output_dir}")

        # Step 9: Write data as Parquet with partitioning by year and month
        augmented_df.write \
            .partitionBy("year", "month") \
            .mode("overwrite") \
            .parquet(output_dir)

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
