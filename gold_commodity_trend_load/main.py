#!/usr/bin/env python3
# gold_commodity_trend_load_spark_to_postgres.py
# Standalone: PySpark -> transform -> PostgreSQL (handles NaN / Null cleanly)

import os
import uuid
import logging
from datetime import datetime
import pyspark
from pyspark.sql import SparkSession, DataFrame
import psycopg2
from psycopg2.extras import execute_batch
from pathlib import Path
from pyspark.sql import functions as F  # Correct import for PySpark functions
# =========================
# Logging Setup
# =========================
LOG_FILE = r"D:\Inventory_ETL\gold_commodity_trend_load\gold_commodity_trend_load.log"
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)

logger = logging.getLogger("gold_commodity_trend_load")
logger.setLevel(logging.INFO)

file_handler = logging.FileHandler(LOG_FILE, mode="a", encoding="utf-8")
console_handler = logging.StreamHandler()
formatter = logging.Formatter("%(message)s")
file_handler.setFormatter(formatter)
console_handler.setFormatter(formatter)

if not logger.handlers:
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

# =========================
# Config
# =========================
SOURCE_PATH = r"D:/ETL_Parquet_Output"  # Path where the Parquet files are located
POSTGRES = dict(
    host="192.168.7.35",
    port="5432",
    db="AWS_Inventory",
    user="swdev",
    password="swdev",
)
PG_JDBC_URL = f"jdbc:postgresql://{POSTGRES['host']}:{POSTGRES['port']}/{POSTGRES['db']}"
PG_DRIVER = "org.postgresql.Driver"

RUN_ID = "latest"
TARGET_SCHEMA = f"run_{RUN_ID}"
TARGET_TABLE = "commodity_trends"

BATCH_SIZE = "5000"
OVERWRITE_TRUNCATE = True

PG_JAR = r"D:\libs\postgresql-42.7.7.jar"


# =========================
# PySpark helpers
# =========================
def init_spark_session() -> SparkSession:
    spark = SparkSession.builder \
        .appName("gold_commodity_trend_load") \
        .config("spark.jars", PG_JAR) \
        .config("spark.driver.extraClassPath", PG_JAR) \
        .config("spark.executor.extraClassPath", PG_JAR) \
        .getOrCreate()
    return spark


def read_parquet_data(spark: SparkSession, table_name: str) -> DataFrame:
    path = os.path.join(SOURCE_PATH, table_name)
    logger.info(f"Loading data from {path}")
    return spark.read.parquet(path)


# =========================
# Postgres helpers
# =========================
def _get_postgres_connection_params() -> dict:
    postgres_host = "192.168.7.35"
    postgres_port = "5432"
    postgres_db = "AWS_Inventory"
    postgres_user = "swdev"
    postgres_password = "swdev"

    required = {"DB_HOST": postgres_host, "DB_DBNAME": postgres_db, "DB_USER": postgres_user}
    missing = [k for k, v in required.items() if not v]
    if missing:
        raise ValueError(f"Missing required PostgreSQL parameters: {missing}")

    return {
        "host": postgres_host,
        "port": postgres_port,
        "db": postgres_db,
        "user": postgres_user,
        "password": postgres_password,
        "url": f"postgresql://{postgres_user}:{postgres_password}@{postgres_host}:{postgres_port}/{postgres_db}",
    }


def execute_commands(conn, sql_commands: list):
    try:
        with conn.cursor() as cursor:
            for command in sql_commands:
                logger.info(f"Executing SQL: {command}")
                cursor.execute(command)
            conn.commit()
    except Exception as error:
        logger.error(f"Error executing commands: {error}")
        raise


def ensure_schema_exists(conn, schema_name: str):
    logger.info(f"Ensuring schema exists: {schema_name}")
    create_schema_sql = f"CREATE SCHEMA IF NOT EXISTS {schema_name};"
    try:
        with conn.cursor() as cursor:
            cursor.execute(create_schema_sql)
            conn.commit()
        logger.info(f"Schema ensured: {schema_name}")
    except Exception as error:
        logger.error(f"Failed to create schema {schema_name}: {str(error)}")
        raise


def create_table_if_needed(df: DataFrame, table_name: str, pg_params: dict, conn):
    # Using Spark's schema to create PostgreSQL table schema
    type_mapping = {
        'IntegerType': 'INTEGER',
        'LongType': 'BIGINT',
        'FloatType': 'REAL',
        'DoubleType': 'DOUBLE PRECISION',
        'StringType': 'TEXT',
        'BooleanType': 'BOOLEAN',
        'TimestampType': 'TIMESTAMP',
    }

    try:
        with conn.cursor() as cursor:
            cursor.execute(f"DROP TABLE IF EXISTS {table_name} CASCADE")
            column_defs = []
            for field in df.schema.fields:
                key = str(field.dataType)
                pg_type = type_mapping.get(key, 'TEXT')
                column_defs.append(f"{field.name} {pg_type}")
            create_sql = f"CREATE TABLE {table_name} ({', '.join(column_defs)})"
            logger.info(f"Creating table: {create_sql}")
            cursor.execute(create_sql)
            conn.commit()
    except Exception as error:
        logger.error(f"Error creating table {table_name}: {error}")
        raise


def to_pg_scalar(v):
    if v is None:
        return None
    try:
        if isinstance(v, datetime):
            return v
    except Exception:
        pass
    return v


def insert_data_to_postgres(df: DataFrame, table_name: str, schema_name: str, mode: str = "overwrite"):
    pg_params = _get_postgres_connection_params()
    full_table = f"{schema_name}.{table_name}"
    record_count = df.count()

    logger.info(f"PostgreSQL URL: {pg_params['url']}")
    logger.info(f"Target table: {full_table}")
    logger.info(f"Records: {record_count}")
    logger.info(f"Write mode: {mode}")

    conn = psycopg2.connect(
        dbname=pg_params["db"],
        user=pg_params["user"],
        password=pg_params["password"],
        host=pg_params["host"],
        port=pg_params["port"]
    )
    cursor = conn.cursor()

    try:
        ensure_schema_exists(conn, schema_name)
        if mode == "overwrite":
            create_table_if_needed(df, full_table, pg_params, conn)
            execute_commands(conn, [f"TRUNCATE TABLE {full_table};"])
            logger.info("Table prepared for INSERT")

        columns = df.columns
        rows = []
        for row in df.collect():
            rows.append(tuple(to_pg_scalar(v) for v in row))

        placeholders = ', '.join(['%s'] * len(columns))
        insert_q = f"INSERT INTO {full_table} ({', '.join(columns)}) VALUES ({placeholders})"
        execute_batch(cursor, insert_q, rows, page_size=1000)
        conn.commit()
        logger.info(f"Inserted {record_count} rows into {full_table}")

    except Exception as error:
        logger.error(f"Error inserting data into PostgreSQL: {error}")
        conn.rollback()
        raise
    finally:
        cursor.close()
        conn.close()


def add_primary_key(conn, table_name: str, schema_name: str, pk_column_name: str):
    full_table = f"{schema_name}.{table_name}"
    sql = f"ALTER TABLE {full_table} ADD CONSTRAINT pk_{table_name} PRIMARY KEY ({pk_column_name});"
    logger.info(f"Adding PRIMARY KEY on {full_table}({pk_column_name})")
    try:
        execute_commands(conn, [sql])
        logger.info("PRIMARY KEY added")
    except Exception as e:
        logger.warning(f"Could not add PRIMARY KEY ({e}). Continuing.")


# =========================
# Transform
# =========================
def transform_commodity_data(df: DataFrame, period_type: str) -> DataFrame:
    if period_type not in ("weekly", "monthly"):
        raise ValueError("period_type must be 'weekly' or 'monthly'")

    logger.info(f"Starting commodity data transformation for {period_type}")

    # Make a copy of the dataframe (PySpark works with lazy evaluation, so this ensures we don't modify the original data)
    df = df

    # Handle date conversion for 'week' or 'month' columns
    if period_type == "weekly":
        df = df.withColumn("week", F.to_date("week", "yyyy-MM-dd"))
    else:
        df = df.withColumn("month", F.to_date("month", "yyyy-MM-dd"))

    # Add an 'id' column with a unique UUID
    df = df.withColumn("id", F.lit(str(uuid.uuid4())))

    # Add a 'processing_timestamp' column with the current timestamp
    df = df.withColumn("processing_timestamp", F.current_timestamp())

    # Round columns that start with 'smoothed_avg_' and 'smoothed_min_'
    for c in [col for col in df.columns if col.startswith("smoothed_avg_")]:
        new_col_name = c.replace("smoothed_avg_", "avg_")
        df = df.withColumn(new_col_name, F.round(F.col(c), 2))

    for c in [col for col in df.columns if col.startswith("smoothed_min_")]:
        new_col_name = c.replace("smoothed_min_", "min_")
        df = df.withColumn(new_col_name, F.round(F.col(c), 2))

    # Select the required columns for the final DataFrame
    base_cols = [
        "id",
        "commodity_id",
        "subcommodity_id",
        "subsubcommodity_id",
        "part_count",
        "processing_timestamp"
    ]

    if period_type == "weekly":
        base_cols.append("week")
    else:
        base_cols.append("month")

    # Create the final DataFrame with the necessary columns
    out_df = df.select(*base_cols, *[col for col in df.columns if col.startswith("avg_") or col.startswith("min_")])

    logger.info(f"Commodity data transformation completed for {period_type}")
    logger.info(f"Renamed {len([col for col in df.columns if col.startswith('smoothed_')])} smoothed columns")

    return out_df


# =========================
# Main
# =========================
def main():
    spark = None
    pg_conn = None
    try:
        logger.info("Starting job: gold_commodity_trend_load")
        logger.info(f"Source path: {SOURCE_PATH}")

        # Initialize Spark session
        spark = init_spark_session()

        logger.info("Loading weekly commodity trends (Parquet)")
        weekly = read_parquet_data(spark, "commodity_trends_weekly")
        logger.info("Loading monthly commodity trends (Parquet)")
        monthly = read_parquet_data(spark, "commodity_trends_monthly")

        if weekly.count() > 0:
            logger.info(f"Weekly rows: {weekly.count()}")
            weekly_out = transform_commodity_data(weekly, "weekly")
        else:
            logger.info("Weekly input empty; skipping weekly load")

        if monthly.count() > 0:
            logger.info(f"Monthly rows: {monthly.count()}")
            monthly_out = transform_commodity_data(monthly, "monthly")
        else:
            logger.info("Monthly input empty; skipping monthly load")

        pg_params = _get_postgres_connection_params()
        logger.info(f"Connecting to PostgreSQL: {pg_params['url']}")
        pg_conn = psycopg2.connect(
            dbname=pg_params["db"],
            user=pg_params["user"],
            password=pg_params["password"],
            host=pg_params["host"],
            port=pg_params["port"]
        )

        if weekly.count() > 0:
            insert_data_to_postgres(weekly_out, "commodity_trends_weekly", TARGET_SCHEMA)
            add_primary_key(pg_conn, "commodity_trends_weekly", TARGET_SCHEMA, "id")

        if monthly.count() > 0:
            insert_data_to_postgres(monthly_out, "commodity_trends_monthly", TARGET_SCHEMA)
            add_primary_key(pg_conn, "commodity_trends_monthly", TARGET_SCHEMA, "id")

        logger.info("Commodity loading job completed successfully!")

    except Exception as e:
        logger.error(f"Job failed: {e}")
        raise
    finally:
        if pg_conn is not None:
            try:
                pg_conn.close()
            except Exception:
                pass
        if spark is not None:
            try:
                spark.stop()
            except Exception:
                pass
        logger.info("Job finished.")


if __name__ == "__main__":
    main()
