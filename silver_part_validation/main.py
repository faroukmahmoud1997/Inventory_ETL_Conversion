# silver_part_validation.py
#!/usr/bin/env python3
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
    SILVER_PARTS_DEDUPLICATED_OUTPUT,
    SILVER_PARTS_VALIDATED_OUTPUT,
    ensure_directory,
)
from common_utils import create_spark_session

# -----------------------------------------------------------------------------
# Logging configuration
# -----------------------------------------------------------------------------
logger = logging.getLogger("silver_part_validation")
logger.setLevel(logging.INFO)

console_handler = logging.StreamHandler(sys.stdout)
formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler("silver_part_validation.log", encoding="utf-8")
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

# -----------------------------------------------------------------------------
# Config
# -----------------------------------------------------------------------------
JOB_NAME = "silver_part_validation"

INPUT_DIR = str(SILVER_PARTS_DEDUPLICATED_OUTPUT)
OUTPUT_DIR = str(SILVER_PARTS_VALIDATED_OUTPUT)

# For deduplication
KEY_COL = "part_id"
TS_COL = "processing_timestamp"

# Column rename mapping (only if present)
COLUMN_RENAMES = {
    "category": "commodity",
    "sub_cat_0": "subcommodity",
    "sub_cat_1": "subsubcommodity",
    "normalized_package_name": "package_name",
    "z2_part_number": "part_number",
}

# Textual columns to trim + blank->null
COLUMNS_TO_CLEAN = [
    "commodity",
    "subcommodity",
    "subsubcommodity",
    "part_grade",
    "package_name",
    "z2_manufacturer",
    "pl_name",
    "part_number",
]

# Numeric coercions (if present)
NUMERIC_CASTS = {
    "part_id": "long",
    "min_order_qty": "long",
    "end_of_life": "int",
}

SOURCE_SYSTEM = "csv_upload"
SOURCE_FILE_PATH = "silver_parts_deduplicated"

# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def df_is_empty(df: DataFrame) -> bool:
    """Avoid df.rdd.isEmpty(); use DataFrame.isEmpty() if available, else limit(1).count()."""
    try:
        return df.isEmpty()
    except AttributeError:
        return df.limit(1).count() == 0

def analyze_duplicates(df: DataFrame) -> dict:
    total_records = df.count()
    distinct_records = df.dropDuplicates().count()  # exact dup removal over all columns
    exact_duplicates = total_records - distinct_records

    part_dups = df.groupBy(KEY_COL).count().filter(F.col("count") > 1)
    duplicate_part_ids = part_dups.count()
    total_duplicate_records = (
        part_dups.agg(F.sum("count").alias("sum_count")).first()[0] or 0
        if duplicate_part_ids > 0
        else 0
    )

    return {
        "total_records": total_records,
        "distinct_records": distinct_records,
        "exact_duplicates": exact_duplicates,
        "duplicate_part_ids": duplicate_part_ids,
        "total_duplicate_records": int(total_duplicate_records),
    }

def log_duplicate_statistics(stats: dict):
    logger.info("=== Duplicate Analysis Results ===")
    logger.info(f"Total records: {stats['total_records']}")
    logger.info(f"Distinct records: {stats['distinct_records']}")
    logger.info(f"Exact duplicates: {stats['exact_duplicates']}")
    logger.info(f"Part IDs with duplicates: {stats['duplicate_part_ids']}")
    logger.info(f"Total records with duplicate part IDs: {stats['total_duplicate_records']}")
    if stats["total_records"] > 0:
        pct = (stats["exact_duplicates"] / stats["total_records"]) * 100
        logger.info(f"Exact duplicate percentage: {pct:.2f}%")

def deduplicate_parts(df: DataFrame) -> DataFrame:
    logger.info("Deduplicating parts using latest processing timestamp")
    required = [KEY_COL, TS_COL]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Required columns missing for deduplication: {missing}")

    df = df.withColumn(TS_COL, F.col(TS_COL).cast("timestamp"))
    win = Window.partitionBy(KEY_COL).orderBy(F.desc_nulls_last(TS_COL))

    result = (
        df.withColumn("row_number", F.row_number().over(win))
          .filter(F.col("row_number") == 1)
          .drop("row_number")
    )

    orig = df.count()
    out = result.count()
    logger.info("Deduplication completed:")
    logger.info(f"  Original records: {orig}")
    logger.info(f"  Deduplicated records: {out}")
    logger.info(f"  Records removed: {orig - out}")
    if orig > 0:
        logger.info(f"  Removal percentage: {((orig - out) / orig) * 100:.2f}%")

    return result

def rename_columns_if_exist(df: DataFrame, mapping: dict) -> DataFrame:
    for old, new in mapping.items():
        if old in df.columns:
            logger.info(f"Renaming column: {old} -> {new}")
            df = df.withColumnRenamed(old, new)
    return df

def clean_string_columns(df: DataFrame, cols: list) -> DataFrame:
    for c in cols:
        if c in df.columns:
            logger.info(f"Cleaning column: {c}")
            # trim, and convert empty strings to null
            df = df.withColumn(
                c,
                F.when(F.col(c).isNull(), F.lit(None))
                 .when(F.trim(F.col(c).cast("string")) == "", F.lit(None))
                 .otherwise(F.trim(F.col(c).cast("string")))
            )
    return df

def cast_numeric_if_exist(df: DataFrame, casts: dict) -> DataFrame:
    """
    Safely cast columns to numeric types, converting invalid values to NULL.
    Uses try_cast to avoid errors on malformed data.
    """
    for c, spark_type in casts.items():
        if c in df.columns:
            logger.info(f"Casting column to {spark_type}: {c}")
            # Use try_cast to safely convert, invalid values become NULL
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` as {spark_type})"))
    return df

# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------
def main():
    spark = None
    try:
        # Use centralized Spark session configuration
        spark = create_spark_session(JOB_NAME)

        logger.info(f"[START] Starting job: {JOB_NAME} | Spark {spark.version}")
        logger.info(f"[INPUT] Input directory: {INPUT_DIR}")
        logger.info(f"[OUTPUT] Output directory: {OUTPUT_DIR}")

        if not os.path.exists(INPUT_DIR):
            raise FileNotFoundError(f"Input folder not found at: {INPUT_DIR}")

        df = spark.read.parquet(INPUT_DIR)

        if df_is_empty(df):
            logger.warning("No data found in silver_parts_deduplicated.")
            return

        logger.info("[SCHEMA] Initial schema:")
        df.printSchema()

        # Duplicate analysis
        stats = analyze_duplicates(df)
        log_duplicate_statistics(stats)

        # Deduplicate by latest processing_timestamp per part_id
        df = deduplicate_parts(df)

        # Metadata
        df = (df
              .withColumn("source_system", F.lit(SOURCE_SYSTEM))
              .withColumn("source_file_path", F.lit(SOURCE_FILE_PATH))
              .withColumn("processing_date", F.lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S"))))

        # Renames
        df = rename_columns_if_exist(df, COLUMN_RENAMES)

        # Clean textuals (trim + blank->null) if present
        df = clean_string_columns(df, COLUMNS_TO_CLEAN)

        # Numeric casts
        df = cast_numeric_if_exist(df, NUMERIC_CASTS)

        # Write out
        ensure_directory(SILVER_PARTS_VALIDATED_OUTPUT)
        (df.write
           .mode("overwrite")
           .parquet(OUTPUT_DIR))

        logger.info("[OK] Job completed successfully!")
        logger.info(f"Validated data saved to: {OUTPUT_DIR}")

    except Exception as e:
        logger.exception(f"Job failed with error: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("[DONE] Job finished.")

if __name__ == "__main__":
    main()
