#!/usr/bin/env python3
import os
import sys
import logging
from pathlib import Path
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame, functions as F

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import ensure_directory, SILVER_PART_PRICE_EVENTS_DEDUPLICATED_OUTPUT, SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT
from common_utils import create_spark_session

# =========================
# Logging setup
# =========================
logger = logging.getLogger("silver_part_price_events_cleanse")
logger.setLevel(logging.INFO)
fmt = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")

ch = logging.StreamHandler(sys.stdout)
ch.setFormatter(fmt)
logger.addHandler(ch)

fh = logging.FileHandler("silver_part_price_events_cleanse.log", encoding="utf-8")
fh.setFormatter(fmt)
logger.addHandler(fh)

# =========================
# Config
# =========================
JOBS_ROOT = Path.cwd().parent

INPUT_PATH = str(SILVER_PART_PRICE_EVENTS_DEDUPLICATED_OUTPUT)
OUTPUT_PATH = str(SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT)

SOURCE_SYSTEM = "silver_price_events_deduplicated"
RUN_ID = "latest"
WRITE_MODE = "overwrite"

ENABLE_OUTLIER_DETECTION = True
OUTLIER_STRATEGY = "iqr"

PART_ID_COLUMN = "part_id"
SUPPLIER_COLUMN = "seller_id"

IQR_MULTIPLIER = 1.5
IQR_MIN_PCTL = 0.05
IQR_MAX_PCTL = 0.65

numeric_columns = [
    "price_1", "price_10", "price_100", "price_1000",
    "price_10000", "price_100000", "price_1000000",
    "stock", "lead_time"
]

# =========================
# Helpers
# =========================
def df_is_empty(df: DataFrame) -> bool:
    try:
        return df.isEmpty()
    except AttributeError:
        return df.limit(1).count() == 0

def validate_input_data(df: DataFrame) -> DataFrame:
    required = ["part_id", "seller_id", "last_checked_date"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    df2 = df.filter(
        F.col("part_id").isNotNull() &
        F.col("seller_id").isNotNull() &
        F.col("last_checked_date").isNotNull()
    )
    invalid_count = df.count() - df2.count()
    if invalid_count > 0:
        logger.warning(f"Removed {invalid_count} rows with invalid IDs or timestamps")
    return df2

def convert_numeric_types(df: DataFrame) -> DataFrame:
    available = [c for c in numeric_columns if c in df.columns]
    for c in available:
        df = df.withColumn(c, F.col(c).cast("double"))
    logger.info(f"Converted numeric columns: {available}")
    return df

# =========================
# IQR Outlier Detection
# =========================
def flag_outliers_iqr(df: DataFrame, cols: list[str]) -> DataFrame:
    logger.info(f"Running IQR-based outlier detection on: {cols}")
    out = df
    for c in cols:
        if c not in df.columns:
            out = out.withColumn(f"{c}_is_outlier", F.lit(False))
            continue

        q = out.approxQuantile(c, [IQR_MIN_PCTL, IQR_MAX_PCTL], 0.01)
        if len(q) < 2 or q[0] is None or q[1] is None:
            out = out.withColumn(f"{c}_is_outlier", F.lit(False))
            continue

        q1, q3 = q
        iqr = q3 - q1
        lower, upper = q1 - IQR_MULTIPLIER * iqr, q3 + IQR_MULTIPLIER * iqr

        out = out.withColumn(
            f"{c}_is_outlier",
            (F.col(c) < F.lit(lower)) | (F.col(c) > F.lit(upper))
        )
    logger.info("IQR outlier detection complete.")
    return out

# =========================
# Augmentation
# =========================
def augment_data(df: DataFrame, source_system: str, run_id: str) -> DataFrame:
    return (
        df
        .withColumn("processing_timestamp", F.current_timestamp())
        .withColumn("processing_date", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("source_system", F.lit(source_system))
        .withColumn("run_id", F.lit(run_id))
    )

# =========================
# Main
# =========================
def main():
    spark = None
    try:
        spark = create_spark_session("silver_part_price_events_cleanse")

        logger.info("Starting job: silver_part_price_events_cleanse")
        logger.info(f"Spark {spark.version}")
        logger.info(f"Reading input from: {INPUT_PATH}")

        if not os.path.exists(INPUT_PATH):
            logger.warning(f"Input path not found: {INPUT_PATH}")
            return

        df_in = spark.read.parquet(INPUT_PATH)
        if df_is_empty(df_in):
            logger.warning("Input is empty; exiting.")
            return

        df_valid = validate_input_data(df_in)
        df_typed = convert_numeric_types(df_valid)

        if ENABLE_OUTLIER_DETECTION and OUTLIER_STRATEGY.lower() == "iqr":
            df_flagged = flag_outliers_iqr(df_typed, numeric_columns)
        else:
            logger.info("Skipping outlier detection.")
            df_flagged = df_typed

        df_aug = augment_data(df_flagged, SOURCE_SYSTEM, RUN_ID)

        logger.info(f"Writing cleansed data to: {OUTPUT_PATH}")
        ensure_directory(SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT)
        df_aug.write.mode(WRITE_MODE).parquet(OUTPUT_PATH)
        logger.info(f"Job completed successfully: {OUTPUT_PATH}")

    except Exception as e:
        logger.exception(f"Job failed: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("Job finished.")

if __name__ == "__main__":
    main()
