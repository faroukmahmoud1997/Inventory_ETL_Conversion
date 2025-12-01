#!/usr/bin/env python3
import os
import sys
import logging
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window
from pyspark import StorageLevel

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    ensure_directory,
    SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT,
    SILVER_PART_TREND_AGGREGATED_OUTPUT,
    SILVER_PARTS_ENRICHED_OUTPUT,
    LOG_BASE_DIR,
)
from common_utils import (
    create_spark_session,
    ProgressTracker,
    log_dataframe_stats,
    repartition_for_large_dataset,
)

# =========================
# Logging Configuration
# =========================
# Use centralized logging directory
LOG_DIR = ensure_directory(LOG_BASE_DIR / "silver_part_trend_aggregation")
LOG_FILE = LOG_DIR / "silver_part_trend_aggregation.log"

logger = logging.getLogger("silver_part_trend_aggregation")
logger.setLevel(logging.INFO)

formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

console_handler = logging.StreamHandler(sys.stdout)
console_handler.setFormatter(formatter)
file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
file_handler.setFormatter(formatter)

logger.addHandler(console_handler)
logger.addHandler(file_handler)

# =========================
# Config
# =========================
PRICE_EVENTS_PATH = str(SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT)
PARTS_PATH = str(SILVER_PARTS_ENRICHED_OUTPUT)

OUTPUT_WEEKLY_PART = str(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_weekly")
OUTPUT_MONTHLY_PART = str(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_monthly")
OUTPUT_WEEKLY_SELLER = str(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_seller_weekly")
OUTPUT_MONTHLY_SELLER = str(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_seller_monthly")

SOURCE_SYSTEM = "silver_price_events"
RUN_ID = "latest"
WRITE_MODE = "overwrite"

numeric_columns = [
    "price_1", "price_10", "price_100", "price_1000",
    "price_10000", "price_100000", "price_1000000",
    "stock", "lead_time"
]

# =========================
# Helper Functions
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

def validate_join_inputs(price_df, parts_df):
    required_price = ["part_id", "last_checked_date", "seller_id"]
    required_parts = [
        "part_id", "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "grade_id", "package_id", "pl_id", "manufacturer_id"
    ]
    missing_price = [c for c in required_price if c not in price_df.columns]
    missing_parts = [c for c in required_parts if c not in parts_df.columns]
    if missing_price or missing_parts:
        raise ValueError(f"Missing columns. price_events: {missing_price}, parts_enriched: {missing_parts}")

def join_price_events_with_parts(price_df, parts_df):
    validate_join_inputs(price_df, parts_df)
    join_cols = ["part_id"]

    # Get column names from both DataFrames
    price_cols = set(price_df.columns)
    parts_cols = set(parts_df.columns)

    # Find duplicate columns (excluding join key)
    duplicate_cols = (price_cols & parts_cols) - set(join_cols)

    if duplicate_cols:
        logger.info(f"[JOIN] Dropping duplicate columns from parts_df: {duplicate_cols}")
        # Drop duplicate columns from parts_df before joining
        parts_df = parts_df.drop(*duplicate_cols)

    joined = price_df.join(parts_df, on=join_cols, how="inner")
    logger.info(f"[JOIN] Join completed successfully")
    return joined

# =========================
# Aggregation Functions
# =========================
def create_weekly_anchors(df):
    df = df.withColumn("last_checked_date", F.to_timestamp("last_checked_date"))
    df = df.withColumn("week", F.date_trunc("week", F.col("last_checked_date")))
    df = df.withColumn("year", F.year("last_checked_date"))
    df = df.withColumn("week_number", F.weekofyear("last_checked_date"))
    return df

def create_monthly_anchors(df):
    df = df.withColumn("last_checked_date", F.to_timestamp("last_checked_date"))
    df = df.withColumn("month", F.date_trunc("month", F.col("last_checked_date")))
    df = df.withColumn("year", F.year("last_checked_date"))
    df = df.withColumn("month_number", F.month("last_checked_date"))
    return df

def aggregate_by_group(df, group_cols, by_seller=False):
    available_numeric = [c for c in numeric_columns if c in df.columns]
    if not available_numeric:
        raise ValueError("No numeric columns available for aggregation")

    agg_exprs = [F.count("seller_id").alias("row_count")]
    for c in available_numeric:
        agg_exprs += [
            F.mean(c).alias(f"avg_{c}"),
            F.min(c).alias(f"min_{c}"),
            F.max(c).alias(f"max_{c}")
        ]
    result = df.groupBy(group_cols).agg(*agg_exprs)
    if not by_seller:
        result = result.withColumn("seller_id", F.lit(None).cast("int"))
    return result

def create_weekly_part_seller(df):
    logger.info("Creating weekly part-seller aggregations")
    df = create_weekly_anchors(df)
    group_cols = [
        "part_id", "seller_id", "week", "year", "week_number",
        "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "grade_id", "package_id", "pl_id", "manufacturer_id"
    ]
    return aggregate_by_group(df, group_cols, by_seller=True)

def create_weekly_part(df):
    logger.info("Creating weekly part aggregations (across sellers)")
    df = create_weekly_anchors(df)
    group_cols = [
        "part_id", "week", "year", "week_number",
        "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "grade_id", "package_id", "pl_id", "manufacturer_id"
    ]
    seller_counts = (df.groupBy("part_id", "week")
                       .agg(F.countDistinct("seller_id").alias("seller_count")))
    agg_df = aggregate_by_group(df, group_cols)
    agg_df = agg_df.join(seller_counts, on=["part_id", "week"], how="left")
    return agg_df

def create_monthly_part_seller(df):
    logger.info("Creating monthly part-seller aggregations")
    df = create_monthly_anchors(df)
    group_cols = [
        "part_id", "seller_id", "month", "year", "month_number",
        "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "grade_id", "package_id", "pl_id", "manufacturer_id"
    ]
    return aggregate_by_group(df, group_cols, by_seller=True)

def create_monthly_part(df):
    logger.info("Creating monthly part aggregations (across sellers)")
    df = create_monthly_anchors(df)
    group_cols = [
        "part_id", "month", "year", "month_number",
        "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "grade_id", "package_id", "pl_id", "manufacturer_id"
    ]
    seller_counts = (df.groupBy("part_id", "month")
                       .agg(F.countDistinct("seller_id").alias("seller_count")))
    agg_df = aggregate_by_group(df, group_cols)
    agg_df = agg_df.join(seller_counts, on=["part_id", "month"], how="left")
    return agg_df

# =========================
# Smoothing
# =========================
def apply_smoothing(df, period_col, by_seller):
    logger.info(f"Applying smoothing with 3-period window on {period_col} (by_seller={by_seller})")
    window = (Window.partitionBy("part_id", "seller_id" if by_seller else "part_id")
              .orderBy(period_col)
              .rowsBetween(-1, 1))
    num_cols = [c for c in df.columns if c.startswith(("avg_", "min_", "max_"))]
    for c in num_cols:
        df = df.withColumn(f"smoothed_{c}", F.mean(c).over(window))
    return df

# =========================
# Main Job
# =========================
def main():
    spark = None
    try:
        spark = create_spark_session("silver_part_trend_aggregation")
        spark.sparkContext.setLogLevel("WARN")

        logger.info("[START] Starting job: silver_part_trend_aggregation")

        # Initialize progress tracker
        progress = ProgressTracker(logger, log_interval=100000, operation="Part Trend Aggregation")

        # Load inputs
        logger.info("[LOAD] Reading price events data...")
        price_df = spark.read.parquet(PRICE_EVENTS_PATH)
        log_dataframe_stats(price_df, logger, "Price Events")

        logger.info("[LOAD] Reading parts data...")
        parts_df = spark.read.parquet(PARTS_PATH)
        log_dataframe_stats(parts_df, logger, "Parts Enriched")

        if df_is_empty(price_df) or df_is_empty(parts_df):
            logger.warning("[WARNING] One or more inputs are empty — exiting.")
            return

        # For very large datasets (26GB+), write join to disk first to avoid OOM
        # This trades computation time for guaranteed success with limited memory
        logger.info("[JOIN] Joining price events with parts...")
        joined_df = join_price_events_with_parts(price_df, parts_df)

        # Repartition for better parallelism
        logger.info("[OPTIMIZE] Repartitioning joined data...")
        joined_df = repartition_for_large_dataset(joined_df)

        # Write joined data to intermediate parquet (CRITICAL for large datasets!)
        # This materializes the join ONCE to disk, then we read it back for each aggregation
        # Avoids holding massive dataset in memory across multiple aggregations
        joined_path = SILVER_PART_TREND_AGGREGATED_OUTPUT / "_intermediate_joined"
        logger.info(f"[WRITE-JOIN] Writing joined data to disk: {joined_path}")
        logger.info("[INFO] This avoids OOM by materializing join once to disk")

        ensure_directory(joined_path)
        joined_df.write.mode("overwrite").parquet(str(joined_path))

        logger.info(f"[READ-JOIN] Reading joined data back from: {joined_path}")
        logger.info("[INFO] Each aggregation will read fresh from disk (no memory accumulation)")

        # Free memory from original join
        del joined_df, price_df, parts_df

        # Read back from disk for processing
        # This is memory-efficient because Spark reads incrementally
        joined_df = spark.read.parquet(str(joined_path))

        # Process each aggregation sequentially
        # Each aggregation reads from disk independently (no memory buildup)

        # 1. Weekly Part-Seller
        logger.info("[AGG 1/4] Creating weekly part-seller aggregations...")
        logger.info("[INFO] Reading join from disk...")
        joined_for_agg1 = spark.read.parquet(str(joined_path))
        weekly_seller = create_weekly_part_seller(joined_for_agg1)
        weekly_seller_smooth = apply_smoothing(weekly_seller, "week", True)
        weekly_seller_aug = augment_data(weekly_seller_smooth, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_seller_weekly")
        logger.info(f"[WRITE 1/4] Writing weekly seller trends...")
        weekly_seller_aug.write.mode(WRITE_MODE).parquet(OUTPUT_WEEKLY_SELLER)
        logger.info(f"[COMPLETE 1/4] Weekly seller trends written to {OUTPUT_WEEKLY_SELLER}")
        # Free memory
        del joined_for_agg1, weekly_seller, weekly_seller_smooth, weekly_seller_aug

        # 2. Weekly Part
        logger.info("[AGG 2/4] Creating weekly part aggregations (across sellers)...")
        logger.info("[INFO] Reading join from disk...")
        joined_for_agg2 = spark.read.parquet(str(joined_path))
        weekly_part = create_weekly_part(joined_for_agg2)
        weekly_part_smooth = apply_smoothing(weekly_part, "week", False)
        weekly_part_aug = augment_data(weekly_part_smooth, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_weekly")
        logger.info(f"[WRITE 2/4] Writing weekly part trends...")
        weekly_part_aug.write.mode(WRITE_MODE).parquet(OUTPUT_WEEKLY_PART)
        logger.info(f"[COMPLETE 2/4] Weekly part trends written to {OUTPUT_WEEKLY_PART}")
        del joined_for_agg2, weekly_part, weekly_part_smooth, weekly_part_aug

        # 3. Monthly Part-Seller
        logger.info("[AGG 3/4] Creating monthly part-seller aggregations...")
        logger.info("[INFO] Reading join from disk...")
        joined_for_agg3 = spark.read.parquet(str(joined_path))
        monthly_seller = create_monthly_part_seller(joined_for_agg3)
        monthly_seller_smooth = apply_smoothing(monthly_seller, "month", True)
        monthly_seller_aug = augment_data(monthly_seller_smooth, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_seller_monthly")
        logger.info(f"[WRITE 3/4] Writing monthly seller trends...")
        monthly_seller_aug.write.mode(WRITE_MODE).parquet(OUTPUT_MONTHLY_SELLER)
        logger.info(f"[COMPLETE 3/4] Monthly seller trends written to {OUTPUT_MONTHLY_SELLER}")
        del joined_for_agg3, monthly_seller, monthly_seller_smooth, monthly_seller_aug

        # 4. Monthly Part
        logger.info("[AGG 4/4] Creating monthly part aggregations (across sellers)...")
        logger.info("[INFO] Reading join from disk...")
        joined_for_agg4 = spark.read.parquet(str(joined_path))
        monthly_part = create_monthly_part(joined_for_agg4)
        monthly_part_smooth = apply_smoothing(monthly_part, "month", False)
        monthly_part_aug = augment_data(monthly_part_smooth, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_PART_TREND_AGGREGATED_OUTPUT / "part_monthly")
        logger.info(f"[WRITE 4/4] Writing monthly part trends...")
        monthly_part_aug.write.mode(WRITE_MODE).parquet(OUTPUT_MONTHLY_PART)
        logger.info(f"[COMPLETE 4/4] Monthly part trends written to {OUTPUT_MONTHLY_PART}")
        del joined_for_agg4, monthly_part, monthly_part_smooth, monthly_part_aug

        # Clean up intermediate joined data
        logger.info(f"[CLEANUP] Removing intermediate joined data: {joined_path}")
        import shutil
        try:
            if joined_path.exists():
                shutil.rmtree(joined_path)
                logger.info("[CLEANUP] Intermediate data removed successfully")
        except Exception as cleanup_error:
            logger.warning(f"[CLEANUP] Failed to remove intermediate data: {cleanup_error}")

        elapsed = (datetime.now() - progress.start_time).total_seconds()
        logger.info(f"[SUCCESS] Job completed successfully in {elapsed:.1f}s")
        logger.info(f"[INFO] Processed 4 aggregation types using disk-based approach")

    except Exception as e:
        logger.exception(f"[ERROR] Job failed: {e}")
        raise
    finally:
        if spark:
            spark.stop()
            logger.info("[CLEANUP] Spark session stopped")

if __name__ == "__main__":
    main()
