import os
import sys
import logging
from datetime import datetime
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
    current_time = datetime.utcnow()  # UTC time as a datetime object
    processing_date_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")  # String for the date

    # Add new columns to the DataFrame
    df = df.withColumn("processing_timestamp", lit(current_time)) \
        .withColumn("processing_date", lit(processing_date_str)) \
        .withColumn("source_system", lit(source_system)) \
        .withColumn("run_id", lit(run_id if run_id else ""))

    logger.info("[AUGMENT] Data augmentation complete.")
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

    logger.info("[OK] Column names normalized.")
    return df


# -----------------------------------------------------------------------------
# Main ETL job (DataFrame-based)
# -----------------------------------------------------------------------------
def main():
    try:
        logger.info("[START] Starting bronze_part_price_events_ingest Job...")

        # --- Step 1: Detect paths dynamically ---
        current_dir = os.path.dirname(os.path.abspath(__file__))
        jobs_root = os.path.abspath(os.path.join(current_dir, os.pardir))
        logger.info(f"[PATH] Root Jobs path detected: {jobs_root}")

        # Path to input CSV (inside this job folder)
        input_file_path = os.path.join(current_dir, "parts_history.csv")

        if not os.path.exists(input_file_path):
            raise FileNotFoundError(f"[ERROR] CSV file not found at: {input_file_path}")

        # --- Step 2: Initialize Spark session ---
        spark_builder = SparkSession.builder \
            .appName("bronze_part_price_events_ingest") \
            .master(SparkConfig.MASTER)

        # Apply common Spark configs from centralized config
        for key, value in SparkConfig.get_common_config().items():
            spark_builder = spark_builder.config(key, value)

        spark = spark_builder.getOrCreate()

        # --- Step 3: Read input CSV as DataFrame ---
        raw_df = spark.read.option("header", "true").csv(input_file_path, inferSchema=True)

        if raw_df.count() == 0:
            logger.warning("[WARNING] No data found in the input file.")
            return

        logger.info("[SCHEMA] Initial schema:")
        raw_df.printSchema()

        # --- Step 4: Normalize column names ---
        normalized_df = normalize_column_names(raw_df)

        logger.info("[SCHEMA] Normalized schema:")
        normalized_df.printSchema()

        # --- Step 5: Convert 'last_checked_date' to timestamp and extract year/month ---
        normalized_df = normalized_df.withColumn("last_checked_ts",
                                                 (col("last_checked_date").cast("timestamp")).alias("last_checked_ts"))

        # Extract year and month
        normalized_df = normalized_df.withColumn("year", year("last_checked_ts")) \
            .withColumn("month", month("last_checked_ts"))

        # --- Step 6: Add metadata and augment ---
        normalized_df = normalized_df.withColumn("source_file_path", lit(input_file_path))
        augmented_df = augment_data(normalized_df, source_system=JobSettings.SOURCE_SYSTEM)

        # --- Step 7: Prepare output folder path from centralized config
        output_dir = str(ensure_directory(BRONZE_PART_PRICE_EVENTS_INGEST_OUTPUT))

        # Step 8: Write data as Parquet with partitioning by year and month
        augmented_df.write \
            .partitionBy("year", "month") \
            .mode("overwrite") \
            .parquet(output_dir)

        logger.info("[OK] Job completed successfully! Data saved as Parquet.")
        logger.info(f"[OUTPUT] Saved in directory: {output_dir}")

        # Stop the Spark session
        spark.stop()

    except Exception as error:
        logger.exception(f"❌ Job failed with error: {error}")
        raise


if __name__ == "__main__":
    main()
