import os
import sys
import logging
from datetime import datetime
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
# Main ETL job (DataFrame-based)
# -----------------------------------------------------------------------------
def main():
    try:
        logger.info("[START] Starting Bronze Part Ingest Job...")

        current_dir = os.path.dirname(os.path.abspath(__file__))
        input_file_path = os.path.join(current_dir, "Ti-Profile.csv")
        logger.info(f"[INPUT] Reading CSV file: {input_file_path}")

        # Step 1: Initialize Spark session with the local file system configuration
        spark_builder = SparkSession.builder \
            .appName("Bronze Part Ingest") \
            .master(SparkConfig.MASTER)

        # Apply common Spark configs from centralized config
        for key, value in SparkConfig.get_common_config().items():
            spark_builder = spark_builder.config(key, value)

        spark = spark_builder.getOrCreate()

        # Step 2: Read CSV as DataFrame directly
        raw_df = spark.read.option("header", "true").csv(input_file_path, inferSchema=True)

        logger.info("[SCHEMA] Initial schema:")
        raw_df.printSchema()

        # Step 3: Rename the columns (same as in the original code)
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
            logger.info(f"[CLEAN] Dropping columns: {existing_columns_to_drop}")
            raw_df = raw_df.drop(*existing_columns_to_drop)
        else:
            logger.info("[OK] No columns col20-col40 found to drop")

        # Step 5: Data augmentation
        raw_df = augment_data(raw_df, source_system=JobSettings.SOURCE_SYSTEM)

        # Step 6: Prepare output folder path from centralized config
        output_dir = ensure_directory(BRONZE_PART_INGEST_OUTPUT)

        # Step 7: Write the data to Parquet with overwrite mode
        raw_df.write \
            .mode("overwrite") \
            .format("parquet") \
            .save(str(output_dir))

        logger.info("[OK] Job completed successfully! Data saved as Parquet.")
        logger.info(f"[OUTPUT] Saved in directory: {output_dir}")

        # Stop the Spark session
        spark.stop()

    except Exception as error:
        logger.exception(f"❌ Job failed with error: {error}")
        raise


if __name__ == "__main__":
    main()
