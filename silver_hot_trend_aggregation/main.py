#!/usr/bin/env python3
import os
import sys
import logging
from datetime import datetime
from pathlib import Path
from pyspark.sql import SparkSession, functions as F, Window

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    ensure_directory,
    SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT,
    SILVER_HOT_TREND_AGGREGATED_OUTPUT,
    SILVER_PARTS_ENRICHED_OUTPUT,
)
from common_utils import create_spark_session

# =========================
# Logging Configuration
# =========================
logger = logging.getLogger("silver_hot_trend_aggregation")
logger.setLevel(logging.INFO)
fmt = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")

ch = logging.StreamHandler(sys.stdout)
ch.setFormatter(fmt)
logger.addHandler(ch)

fh = logging.FileHandler("silver_hot_trend_aggregation.log", encoding="utf-8")
fh.setFormatter(fmt)
logger.addHandler(fh)

# =========================
# Config
# =========================
JOBS_ROOT = Path.cwd().parent

PRICE_EVENTS_PATH = str(SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT)
PARTS_ENRICHED_PATH = str(SILVER_PARTS_ENRICHED_OUTPUT)
WEEKLY_OUTPUT_PATH = str(SILVER_HOT_TREND_AGGREGATED_OUTPUT / "weekly")
MONTHLY_OUTPUT_PATH = str(SILVER_HOT_TREND_AGGREGATED_OUTPUT / "monthly")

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
        .withColumn("run_id", F.lit(run_id))
    )

def validate_input_data(df):
    required = ["part_id", "last_checked_date", "commodity_id", "subcommodity_id", "subsubcommodity_id"]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return df

def join_price_events_with_parts(pe_df, parts_df):
    lookup_cols = ["part_id", "commodity_id", "subcommodity_id", "subsubcommodity_id"]
    for col in lookup_cols:
        if col not in parts_df.columns:
            raise ValueError(f"Missing column {col} in parts_enriched")

    joined = (pe_df
              .join(parts_df.select(lookup_cols), on="part_id", how="inner"))
    logger.info(f"Join completed — rows: {joined.count()}")
    return joined

# =========================
# Weekly Aggregation
# =========================
def create_weekly_aggregations(df):
    logger.info("Creating weekly commodity aggregations")
    df = df.withColumn("last_checked_date", F.to_timestamp("last_checked_date"))
    df = df.withColumn("week", F.date_trunc("week", F.col("last_checked_date")))
    df = df.withColumn("year", F.year("last_checked_date"))
    df = df.withColumn("week_number", F.weekofyear("last_checked_date"))

    available_numeric = [c for c in numeric_columns if c in df.columns]

    results = []
    hierarchies = [
        ["commodity_id"],
        ["commodity_id", "subcommodity_id"],
        ["commodity_id", "subcommodity_id", "subsubcommodity_id"]
    ]

    for level in hierarchies:
        group_cols = level + ["week", "year", "week_number"]

        agg_exprs = [
            F.count("part_id").alias("part_count")
        ]
        for c in available_numeric:
            agg_exprs += [
                F.mean(F.col(c)).alias(f"avg_{c}"),
                F.min(F.col(c)).alias(f"min_{c}"),
                F.max(F.col(c)).alias(f"max_{c}")
            ]

        grouped = (df.groupBy(group_cols).agg(*agg_exprs)
                   .withColumn("hierarchy_level", F.lit(len(level))))
        results.append(grouped)

    final_df = results[0]
    for r in results[1:]:
        final_df = final_df.unionByName(r, allowMissingColumns=True)

    logger.info(f"Weekly aggregation complete — rows: {final_df.count()}")
    return final_df

# =========================
# Monthly Aggregation
# =========================
def create_monthly_aggregations(df):
    logger.info("Creating monthly commodity aggregations")
    df = df.withColumn("last_checked_date", F.to_timestamp("last_checked_date"))
    df = df.withColumn("month", F.date_trunc("month", F.col("last_checked_date")))
    df = df.withColumn("year", F.year("last_checked_date"))
    df = df.withColumn("month_number", F.month("last_checked_date"))

    available_numeric = [c for c in numeric_columns if c in df.columns]

    results = []
    hierarchies = [
        ["commodity_id"],
        ["commodity_id", "subcommodity_id"],
        ["commodity_id", "subcommodity_id", "subsubcommodity_id"]
    ]

    for level in hierarchies:
        group_cols = level + ["month", "year", "month_number"]

        agg_exprs = [
            F.count("part_id").alias("part_count")
        ]
        for c in available_numeric:
            agg_exprs += [
                F.mean(F.col(c)).alias(f"avg_{c}"),
                F.min(F.col(c)).alias(f"min_{c}"),
                F.max(F.col(c)).alias(f"max_{c}")
            ]

        grouped = (df.groupBy(group_cols).agg(*agg_exprs)
                   .withColumn("hierarchy_level", F.lit(len(level))))
        results.append(grouped)

    final_df = results[0]
    for r in results[1:]:
        final_df = final_df.unionByName(r, allowMissingColumns=True)

    logger.info(f"Monthly aggregation complete — rows: {final_df.count()}")
    return final_df

# =========================
# Smoothing (Rolling Mean)
# =========================
def apply_smoothing(df, time_col):
    logger.info(f"Applying smoothing over {time_col}")
    window = Window.partitionBy("commodity_id", "subcommodity_id", "subsubcommodity_id", "hierarchy_level") \
                   .orderBy(time_col) \
                   .rowsBetween(-1, 1)

    num_cols = [c for c in df.columns if c.startswith(("avg_", "min_", "max_"))]
    for c in num_cols:
        df = df.withColumn(f"smoothed_{c}", F.mean(F.col(c)).over(window))
    logger.info("Smoothing complete")
    return df

# =========================
# Main Job
# =========================
def main():
    spark = None
    try:
        spark = create_spark_session("silver_hot_trend_aggregation")

        logger.info("Starting job: silver_hot_trend_aggregation")

        if not os.path.exists(PRICE_EVENTS_PATH) or not os.path.exists(PARTS_ENRICHED_PATH):
            raise FileNotFoundError("Input parquet files not found")

        price_df = spark.read.parquet(PRICE_EVENTS_PATH)
        parts_df = spark.read.parquet(PARTS_ENRICHED_PATH)

        if df_is_empty(price_df) or df_is_empty(parts_df):
            logger.warning("One of the input datasets is empty — exiting.")
            return

        joined_df = join_price_events_with_parts(price_df, parts_df)
        validated_df = validate_input_data(joined_df)

        # Weekly trends
        weekly_df = create_weekly_aggregations(validated_df)
        weekly_smoothed = apply_smoothing(weekly_df, "week")
        weekly_final = augment_data(weekly_smoothed, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_HOT_TREND_AGGREGATED_OUTPUT / "weekly")
        weekly_final.write.mode(WRITE_MODE).parquet(WEEKLY_OUTPUT_PATH)
        logger.info(f"Weekly data written to {WEEKLY_OUTPUT_PATH}")

        # Monthly trends
        monthly_df = create_monthly_aggregations(validated_df)
        monthly_smoothed = apply_smoothing(monthly_df, "month")
        monthly_final = augment_data(monthly_smoothed, SOURCE_SYSTEM, RUN_ID)
        ensure_directory(SILVER_HOT_TREND_AGGREGATED_OUTPUT / "monthly")
        monthly_final.write.mode(WRITE_MODE).parquet(MONTHLY_OUTPUT_PATH)
        logger.info(f"Monthly data written to {MONTHLY_OUTPUT_PATH}")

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
