# silver_parts_deduplicated.py
import os
import sys
import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    BRONZE_PART_INGEST_OUTPUT,
    SILVER_PARTS_DEDUPLICATED_OUTPUT,
    ensure_directory,
)
from common_utils import create_spark_session

# -----------------------------------------------------------------------------
# Logging
# -----------------------------------------------------------------------------
logger = logging.getLogger("silver_parts_deduplicated")
logger.setLevel(logging.INFO)

console_handler = logging.StreamHandler()
console_formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
console_handler.setFormatter(console_formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler("silver_parts_deduplicated.log", encoding="utf-8")
file_handler.setFormatter(console_formatter)
logger.addHandler(file_handler)

# -----------------------------------------------------------------------------
# Config (from centralized config)
# -----------------------------------------------------------------------------
JOB_NAME = "silver_parts_deduplicated"
INPUT_DIR = str(BRONZE_PART_INGEST_OUTPUT)
OUTPUT_DIR = str(SILVER_PARTS_DEDUPLICATED_OUTPUT)

REQUIRED_COLS = ["part_id", "processing_timestamp"]

# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def df_is_empty(df: DataFrame) -> bool:
    """
    Avoid df.rdd.isEmpty() to prevent PythonRDD boundary issues.
    Prefer DataFrame.isEmpty() (Spark 3.3+) else fallback to limit/count.
    """
    try:
        # Spark 3.3+
        return df.isEmpty()
    except AttributeError:
        # JVM-side count; avoids PythonRDD
        return df.limit(1).count() == 0

# -----------------------------------------------------------------------------
# Duplicate analysis (Spark)
# -----------------------------------------------------------------------------
def analyze_duplicates(df: DataFrame) -> dict:
    total_records = df.count()
    distinct_records = df.dropDuplicates().count()  # exact-duplicate removal over all columns

    # part_id-level duplication
    dup_counts = (
        df.groupBy("part_id")
          .count()
          .filter(F.col("count") > 1)
    )
    duplicate_part_ids = dup_counts.count()
    total_duplicate_records_row = dup_counts.agg(F.sum("count").alias("sum_count")).collect()[0]
    total_duplicate_records = int(total_duplicate_records_row["sum_count"] or 0)

    stats = {
        "total_records": total_records,
        "distinct_records": distinct_records,
        "exact_duplicates": total_records - distinct_records,
        "duplicate_part_ids": duplicate_part_ids,
        "total_duplicate_records": total_duplicate_records,
    }
    return stats

def log_duplicate_statistics(stats: dict) -> None:
    logger.info("=== Duplicate Analysis Results ===")
    logger.info(f"Total records: {stats['total_records']}")
    logger.info(f"Distinct records: {stats['distinct_records']}")
    logger.info(f"Exact duplicates: {stats['exact_duplicates']}")
    logger.info(f"Part IDs with duplicates: {stats['duplicate_part_ids']}")
    logger.info(f"Total records with duplicate part IDs: {stats['total_duplicate_records']}")
    if stats["total_records"] > 0:
        pct = (stats["exact_duplicates"] / stats["total_records"]) * 100
        logger.info(f"Exact duplicate percentage: {pct:.2f}%")

# -----------------------------------------------------------------------------
# Deduplication (keep latest per part_id by processing_timestamp)
# -----------------------------------------------------------------------------
def deduplicate_parts(df: DataFrame) -> DataFrame:
    # Make sure processing_timestamp is timestamp
    df = df.withColumn("processing_timestamp", F.col("processing_timestamp").cast("timestamp"))

    # If some rows have null processing_timestamp, keep them last when ordering
    win = Window.partitionBy("part_id").orderBy(F.desc_nulls_last("processing_timestamp"))
    deduped = (
        df.withColumn("row_number", F.row_number().over(win))
          .filter(F.col("row_number") == 1)
          .drop("row_number")
    )

    original_count = df.count()
    dedup_count = deduped.count()
    removed = original_count - dedup_count
    logger.info("✅ Deduplication completed:")
    logger.info(f"  Original records: {original_count}")
    logger.info(f"  Deduplicated records: {dedup_count}")
    logger.info(f"  Records removed: {removed}")
    if original_count > 0:
        logger.info(f"  Removal percentage: {(removed / original_count) * 100:.2f}%")
    return deduped

# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------
def main():
    try:
        logger.info("[START] Starting silver_parts_deduplicated Job...")
        logger.info(f"[INPUT] Input directory: {INPUT_DIR}")
        logger.info(f"[OUTPUT] Output directory: {OUTPUT_DIR}")

        if not os.path.exists(INPUT_DIR):
            raise FileNotFoundError(f"[ERROR] Input folder not found at: {INPUT_DIR}")

        # Use centralized Spark session configuration
        spark = create_spark_session(JOB_NAME)

        # Read bronze parts parquet
        df = spark.read.parquet(INPUT_DIR)
        if df_is_empty(df):
            logger.warning("[WARNING] No data found in the input folder.")
            spark.stop()
            return

        logger.info("[SCHEMA] Input schema:")
        df.printSchema()

        # Validate required columns
        missing = [c for c in REQUIRED_COLS if c not in df.columns]
        if missing:
            raise ValueError(f"[ERROR] Missing required columns: {missing}")

        # Analyze & deduplicate
        stats = analyze_duplicates(df)
        log_duplicate_statistics(stats)
        deduped = deduplicate_parts(df)

        # Add metadata
        deduped = (
            deduped
            .withColumn("source_system", F.lit("bronze_parquet"))
            .withColumn("source_file_path", F.lit(INPUT_DIR))
            .withColumn("processing_date", F.lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
        )

        # Write silver output
        ensure_directory(SILVER_PARTS_DEDUPLICATED_OUTPUT)
        (deduped.write
               .mode("overwrite")
               .parquet(OUTPUT_DIR))

        logger.info("[OK] Job completed successfully!")
        logger.info(f"[OUTPUT] Silver table written to: {OUTPUT_DIR}")

        spark.stop()

    except Exception as e:
        logger.exception(f"[ERROR] Job failed with error: {e}")
        raise

if __name__ == "__main__":
    main()
