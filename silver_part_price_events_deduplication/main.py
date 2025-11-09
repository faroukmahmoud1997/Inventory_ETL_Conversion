#!/usr/bin/env python3
import os
import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# -----------------------------------------------------------------------------
# Logging
# -----------------------------------------------------------------------------
logger = logging.getLogger("silver_part_price_events_deduplication")
logger.setLevel(logging.INFO)

console_handler = logging.StreamHandler(sys.stdout)
formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S")
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

file_handler = logging.FileHandler("silver_part_price_events_deduplication.log", encoding="utf-8")
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

# -----------------------------------------------------------------------------
# Config
# -----------------------------------------------------------------------------
JOB_NAME = "silver_part_price_events_deduplication"

# Parquet input from your bronze price events ingest (partitioned by year/month)
INPUT_DIR = r"D:/ETL_Parquet_Output/bronze_part_price_events_ingest"

# Silver output
OUTPUT_DIR = rf"D:/ETL_Parquet_Output/{JOB_NAME}"

# Optional partition pushdown, e.g. "year = 2025 AND month = 10"
PARTITION_FILTER = None

# Write mode: "overwrite" or "append"
WRITE_MODE = "overwrite"

# Business key for deduplication
DEDUPLICATION_KEYS = ["part_id", "seller_id", "sku", "last_checked_date"]

# Toggle duplicate analysis logging
ENABLE_DUPLICATE_ANALYSIS = False

# Timestamp column used to pick latest record
TS_COL = "processing_timestamp"

SOURCE_SYSTEM = "bronze_raw_price_events"

# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def ensure_required_columns(df: DataFrame, cols: list):
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"❌ Missing required columns: {missing}")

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

def analyze_duplicates(df: DataFrame) -> dict:
    total_records = df.count()
    distinct_records = df.dropDuplicates().count()
    exact_duplicates = total_records - distinct_records

    grp = (
        df.groupBy(*[F.col(c) for c in DEDUPLICATION_KEYS])
          .count()
          .filter(F.col("count") > 1)
    )
    duplicate_business_keys = grp.count()
    total_duplicate_records = 0
    if duplicate_business_keys > 0:
        total_duplicate_records = int(grp.agg(F.sum("count")).first()[0] or 0)

    return {
        "total_records": total_records,
        "distinct_records": distinct_records,
        "exact_duplicates": exact_duplicates,
        "duplicate_business_keys": duplicate_business_keys,
        "total_duplicate_records": total_duplicate_records,
    }

def log_duplicate_statistics(stats: dict):
    logger.info("=== 🧩 Duplicate Analysis Results ===")
    logger.info(f"Total records: {stats['total_records']}")
    logger.info(f"Distinct records: {stats['distinct_records']}")
    logger.info(f"Exact duplicates: {stats['exact_duplicates']}")
    logger.info(f"Business key combinations with duplicates: {stats['duplicate_business_keys']}")
    logger.info(f"Total records with duplicate business keys: {stats['total_duplicate_records']}")
    if stats["total_records"] > 0:
        pct = (stats["exact_duplicates"] / stats["total_records"]) * 100
        logger.info(f"Exact duplicate percentage: {pct:.2f}%")

def deduplicate_price_events(df: DataFrame) -> DataFrame:
    """Keep latest row per business key by processing_timestamp (nulls last)."""
    ensure_required_columns(df, DEDUPLICATION_KEYS + [TS_COL])

    df = df.withColumn(TS_COL, F.col(TS_COL).cast("timestamp"))

    win = Window.partitionBy(*[F.col(c) for c in DEDUPLICATION_KEYS]) \
                .orderBy(F.desc_nulls_last(TS_COL))

    result = (
        df.withColumn("row_number", F.row_number().over(win))
          .filter(F.col("row_number") == 1)
          .drop("row_number")
    )

    orig_cnt = df.count()
    dedup_cnt = result.count()
    removed = orig_cnt - dedup_cnt
    logger.info("✅ Deduplication completed:")
    logger.info(f"  Original records: {orig_cnt}")
    logger.info(f"  Deduplicated records: {dedup_cnt}")
    logger.info(f"  Records removed: {removed}")
    if orig_cnt > 0:
        logger.info(f"  Removal percentage: {(removed / orig_cnt) * 100:.2f}%")
    return result

def augment_data(df: DataFrame, source_system: str) -> DataFrame:
    return (
        df.withColumn("source_system", F.lit(source_system))
          .withColumn("augmented_at", F.current_timestamp())
          .withColumn("processing_date", F.lit(datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    )

# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------
def main():
    spark = None
    try:
        # Slightly friendlier defaults for local Windows runs
        spark = (
            SparkSession.builder
            .appName(JOB_NAME)
            .master("local[*]")
            # Keep heartbeat interval lower than network timeout
            .config("spark.network.timeout", "120s")
            .config("spark.executor.heartbeatInterval", "10s")
            # Optional: ensure scratch space is available (change if needed)
            .config("spark.local.dir", r"D:\spark-tmp")
            .getOrCreate()
        )

        logger.info(f"🚀 Starting job: {JOB_NAME} | Spark {spark.version}")
        logger.info(f"📁 Input directory: {INPUT_DIR}")
        logger.info(f"💾 Output directory: {OUTPUT_DIR}")
        if PARTITION_FILTER:
            logger.info(f"🔎 Partition filter: {PARTITION_FILTER}")

        if not os.path.exists(INPUT_DIR):
            raise FileNotFoundError(f"❌ Input folder not found at: {INPUT_DIR}")

        df = spark.read.parquet(INPUT_DIR)

        if PARTITION_FILTER:
            df = df.filter(F.expr(PARTITION_FILTER))

        logger.info("📊 Input schema:")
        df.printSchema()

        if df_is_empty(df):
            logger.warning("⚠️ Input is empty; nothing to do.")
            return

        ensure_required_columns(df, DEDUPLICATION_KEYS + [TS_COL])

        if ENABLE_DUPLICATE_ANALYSIS:
            stats = analyze_duplicates(df)
            log_duplicate_statistics(stats)
        else:
            logger.info("🔧 Duplicate analysis disabled (set ENABLE_DUPLICATE_ANALYSIS=True to enable).")

        dedup_df = deduplicate_price_events(df)
        augmented_df = augment_data(dedup_df, SOURCE_SYSTEM)

        os.makedirs(OUTPUT_DIR, exist_ok=True)
        (augmented_df.write
            .mode(WRITE_MODE)
            .parquet(OUTPUT_DIR))

        in_cnt = df.count()
        out_cnt = dedup_df.count()
        logger.info("✅ Job completed successfully!")
        logger.info(f"📦 Silver dataset written to: {OUTPUT_DIR}")
        logger.info(f"Input rows: {in_cnt} | Deduplicated rows: {out_cnt} | Removed: {in_cnt - out_cnt}")

    except Exception as e:
        logger.exception(f"❌ Job failed: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("🏁 Job finished.")

if __name__ == "__main__":
    main()
