#!/usr/bin/env python3
import os
import sys
import re
import logging
from pyspark.sql import types as T
import psycopg2
from datetime import datetime, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# =========================
# Logging
# =========================
LOG_FILE = r"D:\Inventory_ETL\gold_part_trend_load\gold_part_trend_load.log"
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)

logger = logging.getLogger("gold_part_trend_load")
logger.setLevel(logging.INFO)

_formatter = logging.Formatter("%(message)s")
if not logger.handlers:
    fh = logging.FileHandler(LOG_FILE, mode="a", encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    fh.setFormatter(_formatter)
    ch.setFormatter(_formatter)
    logger.addHandler(fh)
    logger.addHandler(ch)

# =========================
# Config
# =========================
JOB_NAME = "gold_part_trend_load"
INPUT_DIR = r"D:/ETL_Parquet_Output/"

POSTGRES = dict(
    host="192.168.7.35",
    port="5432",
    db="AWS_Inventory",
    user="swdev",
    password="swdev",
)
PG_JDBC_URL = f"jdbc:postgresql://{POSTGRES['host']}:{POSTGRES['port']}/{POSTGRES['db']}"
PG_DRIVER = "org.postgresql.Driver"
TARGET_SCHEMA = "run_latest"

# =========================
# Helpers
# =========================
def df_is_empty(df: DataFrame) -> bool:
    try:
        return df.isEmpty()
    except AttributeError:
        return df.limit(1).count() == 0

_ID_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
def _safe_ident(name: str) -> str:
    if not _ID_RE.match(name):
        raise ValueError(f"Unsafe identifier: {name}")
    return name

def ensure_schema_exists(pg_conn, schema_name: str):
    schema_name = _safe_ident(schema_name)
    with pg_conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")
    pg_conn.commit()

def create_indexes(pg_conn, schema_name: str, table_name: str, period_type: str, data_level: str):
    """Creates primary key and relevant indexes for performance"""
    schema_name = _safe_ident(schema_name)
    table_name = _safe_ident(table_name)
    pk_name = f"pk_{table_name}_id"
    time_col = "week" if period_type == "weekly" else "month"

    sqls = [
        f"ALTER TABLE {schema_name}.{table_name} ADD CONSTRAINT {pk_name} PRIMARY KEY (id);",
        f"CREATE INDEX IF NOT EXISTS idx_{table_name}_time ON {schema_name}.{table_name} ({time_col});",
        f"CREATE INDEX IF NOT EXISTS idx_{table_name}_part_time ON {schema_name}.{table_name} (part_id, {time_col});",
        f"CREATE INDEX IF NOT EXISTS idx_{table_name}_commodity_time ON {schema_name}.{table_name} (commodity_id, subcommodity_id, subsubcommodity_id, {time_col});",
    ]

    if data_level == "seller":
        sqls.append(
            f"CREATE INDEX IF NOT EXISTS idx_{table_name}_part_seller ON {schema_name}.{table_name} (part_id, seller_id, {time_col});"
        )

    with pg_conn.cursor() as cur:
        for sql in sqls:
            try:
                cur.execute(sql)
                pg_conn.commit()
            except Exception as e:
                logger.warning(f"Index creation warning: {e}")

def transform_part_data(df: DataFrame, period_type: str, data_level: str) -> DataFrame:
    logger.info(f"Transforming {data_level} {period_type} data...")

    # =========================
    # Add UUID + Timestamp
    # =========================
    df = df.withColumn("id", F.expr("uuid()"))
    df = df.withColumn("processing_timestamp", F.current_timestamp())

    # =========================
    # Detect smoothed columns
    # =========================
    smoothed_avg_cols = [c for c in df.columns if c.startswith("smoothed_avg_")]
    smoothed_min_cols = [c for c in df.columns if c.startswith("smoothed_min_")]

    # =========================
    # Convert and round smoothed columns
    # =========================
    for col_name in smoothed_avg_cols:
        new_col = col_name.replace("smoothed_avg_", "avg_")
        df = df.withColumn(
            new_col,
            F.round(F.col(col_name).cast(T.DoubleType()), 2)
        )

    for col_name in smoothed_min_cols:
        new_col = col_name.replace("smoothed_min_", "min_")
        df = df.withColumn(
            new_col,
            F.round(F.col(col_name).cast(T.DoubleType()), 2)
        )

    # =========================
    # Base columns
    # =========================
    base_columns = [
        "id", "part_id", "seller_id", "commodity_id", "subcommodity_id", "subsubcommodity_id",
        "grade_id", "package_id", "pl_id", "manufacturer_id",
    ]

    if "seller_count" in df.columns:
        base_columns.append("seller_count")

    # =========================
    # Handle period columns (week/month)
    # =========================
    if period_type == "weekly" and "week" in df.columns:
        df = df.withColumn("week", F.to_date("week"))
        base_columns.append("week")
    elif period_type == "monthly" and "month" in df.columns:
        df = df.withColumn("month", F.to_date("month"))
        base_columns.append("month")

    # =========================
    # Collect final columns
    # =========================
    smoothed_columns = [
        c.replace("smoothed_avg_", "avg_") for c in smoothed_avg_cols
    ] + [
        c.replace("smoothed_min_", "min_") for c in smoothed_min_cols
    ]

    final_columns = [
        c for c in base_columns if c in df.columns
    ] + [
        c for c in smoothed_columns if c in df.columns
    ] + ["processing_timestamp"]

    # =========================
    # Select final set of columns
    # =========================
    df = df.select(*[c for c in final_columns if c in df.columns])

    logger.info(f"Transformation completed for {data_level} {period_type}")
    logger.info(f"Total columns selected: {len(final_columns)}")
    logger.info(f"Columns: {final_columns}")

    return df
# =========================
# Main
# =========================
def main():
    spark = None
    try:
        jar = r"D:\libs\postgresql-42.7.7.jar"
        spark = (SparkSession.builder
                 .appName(JOB_NAME)
                 .master("local[*]")
                 .config("spark.jars", jar)
                 .config("spark.driver.extraClassPath", jar)
                 .config("spark.executor.extraClassPath", jar)
                 .getOrCreate())

        logger.info(f"Starting job: {JOB_NAME} | Spark {spark.version}")

        jobs = [
            ("part_trends_monthly", "part_trends_monthly", "monthly", "part", -1),
            ("part_trends_weekly", "part_trends_weekly", "weekly", "part", 6),
            ("part_trends_seller_weekly", "part_seller_trends_weekly", "weekly", "seller", 0),
            ("part_trends_seller_monthly", "part_seller_trends_monthly", "monthly", "seller", -1),
        ]

        for table_input, table_output, period, level, retention in jobs:
            logger.info("=" * 40)
            logger.info(f"Processing {level} {period} → {table_output}")
            logger.info("=" * 40)

            input_path = os.path.join(INPUT_DIR, table_input)
            if not os.path.exists(input_path):
                logger.warning(f"{input_path} does not exist; skipping.")
                continue

            df = spark.read.parquet(input_path)
            if df_is_empty(df):
                logger.warning(f"{table_input} is empty; skipping.")
                continue

            if period == "weekly" and retention > 0 and "week" in df.columns:
                cutoff = datetime.now() - timedelta(weeks=retention)
                df = df.filter(F.col("week") >= F.lit(cutoff.strftime("%Y-%m-%d")))
                logger.info(f"Retention applied: last {retention} weeks")

            df_out = transform_part_data(df, period, level)

            # Ensure schema exists
            pg_conn = psycopg2.connect(
                dbname=POSTGRES["db"],
                user=POSTGRES["user"],
                password=POSTGRES["password"],
                host=POSTGRES["host"],
                port=POSTGRES["port"],
            )
            ensure_schema_exists(pg_conn, TARGET_SCHEMA)
            pg_conn.close()

            logger.info(f"Writing to PostgreSQL → {TARGET_SCHEMA}.{table_output}")
            (df_out.write
                  .format("jdbc")
                  .option("url", PG_JDBC_URL)
                  .option("dbtable", f"{_safe_ident(TARGET_SCHEMA)}.{_safe_ident(table_output)}")
                  .option("user", POSTGRES["user"])
                  .option("password", POSTGRES["password"])
                  .option("driver", PG_DRIVER)
                  .option("truncate", "true")
                  .option("batchsize", "5000")
                  .mode("overwrite")
                  .save())

            logger.info("Creating indexes…")
            pg_conn = psycopg2.connect(
                dbname=POSTGRES["db"],
                user=POSTGRES["user"],
                password=POSTGRES["password"],
                host=POSTGRES["host"],
                port=POSTGRES["port"],
            )
            create_indexes(pg_conn, TARGET_SCHEMA, table_output, period, level)
            pg_conn.close()

        logger.info("All trend jobs completed successfully!")

    except Exception as e:
        logger.exception(f"Job failed: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("Job finished.")

if __name__ == "__main__":
    main()
