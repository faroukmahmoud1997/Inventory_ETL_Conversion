#!/usr/bin/env python3
import os
import sys
import logging
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    ensure_directory,
    SILVER_PARTS_VALIDATED_OUTPUT,
    SILVER_FILTER_OPTIONS_OUTPUT,
    SILVER_PARTS_ENRICHED_OUTPUT,
)
from common_utils import create_spark_session

# =========================
# Logging Configuration
# =========================
logger = logging.getLogger("silver_filter_options_creation")
logger.setLevel(logging.INFO)

formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")

console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler("silver_filter_options_creation.log", encoding="utf-8")
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

# =========================
# Config
# =========================
JOBS_ROOT = Path.cwd().parent
PARTS_INPUT_PATH = str(SILVER_PARTS_ENRICHED_OUTPUT)
FILTER_OPTIONS_OUTPUT_PATH = str(SILVER_FILTER_OPTIONS_OUTPUT)

ENABLE_SKIP_LEVEL_COMBINATIONS = True
SOURCE_SYSTEM = "silver_filter_options"
RUN_ID = "latest"  # or None
WRITE_MODE = "overwrite"

REQUIRED_COLUMNS = [
    "part_id", "commodity_id", "subcommodity_id", "subsubcommodity_id",
    "pl_id", "manufacturer_id", "grade_id", "package_id"
]

KEY_COLUMNS = [
    "commodity_id", "subcommodity_id", "subsubcommodity_id",
    "pl_id", "manufacturer_id", "grade_id", "package_id"
]

# =========================
# Helpers
# =========================
def df_is_empty(df):
    try:
        return df.isEmpty()
    except Exception:
        return df.limit(1).count() == 0

def augment_data(df, source_system, run_id):
    return (df
            .withColumn("processing_timestamp", F.current_timestamp())
            .withColumn("processing_date", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
            .withColumn("source_system", F.lit(source_system))
            .withColumn("run_id", F.lit(run_id)))

def validate_input_data(df):
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return df.filter(F.col("part_id").isNotNull() & (F.trim(F.col("part_id")) != ""))

def group_count(df, group_cols):
    return (df.groupBy(group_cols)
              .agg(F.countDistinct("part_id").alias("product_count")))

# =========================
# Core Combinations
# =========================
def create_base_filter_combinations(df):
    logger.info("Creating base filter combinations (Tier 1–4)")
    base = df.select(KEY_COLUMNS + ["part_id"])
    combos = []

    # Tier 1 - Full
    t1 = group_count(base.dropna(subset=KEY_COLUMNS), KEY_COLUMNS)
    combos.append(t1)

    # Tier 2 - No package
    t2 = (base.withColumn("package_id", F.lit(None))
               .dropna(subset=[c for c in KEY_COLUMNS if c != "package_id"]))
    t2 = group_count(t2, KEY_COLUMNS)
    combos.append(t2)

    # Tier 3 - No subsubcommodity
    t3 = (base.withColumn("subsubcommodity_id", F.lit(None))
               .dropna(subset=[c for c in KEY_COLUMNS if c != "subsubcommodity_id"]))
    t3 = group_count(t3, KEY_COLUMNS)
    combos.append(t3)

    # Tier 4 - Essential only
    t4 = (base.withColumn("subcommodity_id", F.lit(None))
               .withColumn("subsubcommodity_id", F.lit(None))
               .withColumn("pl_id", F.lit(None))
               .withColumn("package_id", F.lit(None))
               .dropna(subset=["commodity_id", "manufacturer_id", "grade_id"]))
    t4 = group_count(t4, KEY_COLUMNS)
    combos.append(t4)

    result = combos[0]
    for c in combos[1:]:
        result = result.unionByName(c, allowMissingColumns=True)
    return result

def create_skip_level_combinations(df):
    logger.info("Creating skip-level filter combinations")
    base = df.select(KEY_COLUMNS + ["part_id"])
    combos = []

    # Skip subcommodity + subsubcommodity
    s1 = (base.withColumn("subcommodity_id", F.lit(None))
               .withColumn("subsubcommodity_id", F.lit(None))
               .dropna(subset=["commodity_id", "pl_id", "manufacturer_id", "grade_id", "package_id"]))
    s1 = group_count(s1, KEY_COLUMNS)
    combos.append(s1)

    # Skip subsubcommodity only
    s2 = (base.withColumn("subsubcommodity_id", F.lit(None))
               .dropna(subset=["commodity_id", "subcommodity_id", "pl_id", "manufacturer_id", "grade_id", "package_id"]))
    s2 = group_count(s2, KEY_COLUMNS)
    combos.append(s2)

    # Manufacturer-grade-package only
    s3 = (base.withColumn("commodity_id", F.lit(None))
               .withColumn("subcommodity_id", F.lit(None))
               .withColumn("subsubcommodity_id", F.lit(None))
               .withColumn("pl_id", F.lit(None))
               .dropna(subset=["manufacturer_id", "grade_id", "package_id"]))
    s3 = group_count(s3, KEY_COLUMNS)
    combos.append(s3)

    # PL only
    s4 = (base.withColumn("commodity_id", F.lit(None))
               .withColumn("subcommodity_id", F.lit(None))
               .withColumn("subsubcommodity_id", F.lit(None))
               .withColumn("manufacturer_id", F.lit(None))
               .withColumn("grade_id", F.lit(None))
               .withColumn("package_id", F.lit(None))
               .dropna(subset=["pl_id"]))
    s4 = group_count(s4, KEY_COLUMNS)
    combos.append(s4)

    result = combos[0]
    for c in combos[1:]:
        result = result.unionByName(c, allowMissingColumns=True)
    return result

def combine_filter_combinations(base_df, skip_level_df):
    logger.info("Combining base + skip-level filter combinations")
    combined = base_df.unionByName(skip_level_df, allowMissingColumns=True)
    return (combined.groupBy(KEY_COLUMNS)
                    .agg(F.sum("product_count").alias("product_count")))

# =========================
# Main Job
# =========================
def main():
    spark = None
    try:
        spark = create_spark_session("silver_filter_options_creation")

        logger.info("Starting job: silver_filter_options_creation")

        if not os.path.exists(PARTS_INPUT_PATH):
            raise FileNotFoundError(f"Input parquet not found: {PARTS_INPUT_PATH}")

        parts_df = spark.read.parquet(PARTS_INPUT_PATH)
        if df_is_empty(parts_df):
            logger.warning("Input dataset is empty — exiting.")
            return

        validated = validate_input_data(parts_df)
        base_combos = create_base_filter_combinations(validated)

        if ENABLE_SKIP_LEVEL_COMBINATIONS:
            skip_combos = create_skip_level_combinations(validated)
            combined = combine_filter_combinations(base_combos, skip_combos)
        else:
            combined = base_combos

        final_df = augment_data(combined, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_FILTER_OPTIONS_OUTPUT)
        final_df.write.mode(WRITE_MODE).parquet(FILTER_OPTIONS_OUTPUT_PATH)

        logger.info(f"Filter options written to {FILTER_OPTIONS_OUTPUT_PATH}")
        logger.info("Job completed successfully!")

    except Exception as e:
        logger.exception(f"Job failed: {e}")
        raise
    finally:
        if spark:
            spark.stop()
        logger.info("Spark session stopped.")

if __name__ == "__main__":
    main()
