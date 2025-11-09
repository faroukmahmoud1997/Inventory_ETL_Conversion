#!/usr/bin/env python3
import os
import sys
import re
import logging
import psycopg2
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame

# =========================
# Logging
# =========================
LOG_FILE = r"D:\Inventory_ETL\gold_filter_options_load\gold_filter_options_load.log"
os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)

logger = logging.getLogger("gold_filter_options_load")
logger.setLevel(logging.INFO)
_fmt = logging.Formatter("%(message)s")
if not logger.handlers:
    fh = logging.FileHandler(LOG_FILE, mode="a", encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    fh.setFormatter(_fmt)
    ch.setFormatter(_fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)

# =========================
# Config
# =========================
SOURCE_PATH = r"D:/ETL_Parquet_Output/filter_options"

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
TARGET_TABLE = "filter_options"

BATCH_SIZE = "5000"
OVERWRITE_TRUNCATE = True

PG_JAR = r"D:\libs\postgresql-42.7.7.jar"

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

def create_filter_options_indexes(pg_conn, schema_name: str, table_name: str):
    """
    Adds PK and indexes for filter_options table.
    """
    schema_name = _safe_ident(schema_name)
    table_name = _safe_ident(table_name)
    full_table = f"{schema_name}.{table_name}"

    pk_name = f"pk_{table_name}_id"
    idx_composite = f"idx_{table_name}_composite"
    idx_commodity = f"idx_{table_name}_commodity"
    idx_manufacturer = f"idx_{table_name}_manufacturer"

    do_block = f"""
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint WHERE conname = '{pk_name}'
        ) THEN
            EXECUTE 'ALTER TABLE {full_table} ADD COLUMN IF NOT EXISTS id BIGSERIAL;';
            EXECUTE 'ALTER TABLE {full_table} ADD CONSTRAINT {pk_name} PRIMARY KEY (id);';
        END IF;
    END$$;
    """

    with pg_conn.cursor() as cur:
        cur.execute(do_block)
        cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_commodity} ON {full_table}(commodity_id);")
        cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_manufacturer} ON {full_table}(manufacturer_id);")
        cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_composite} ON {full_table}(commodity_id, subcommodity_id, subsubcommodity_id, pl_id);")
    pg_conn.commit()

def write_to_postgres(df: DataFrame, schema_name: str, table_name: str):
    writer = (
        df.write
          .format("jdbc")
          .option("url", PG_JDBC_URL)
          .option("dbtable", f"{_safe_ident(schema_name)}.{_safe_ident(table_name)}")
          .option("user", POSTGRES["user"])
          .option("password", POSTGRES["password"])
          .option("driver", PG_DRIVER)
          .option("batchsize", BATCH_SIZE)
    )
    if OVERWRITE_TRUNCATE:
        writer = writer.option("truncate", "true").mode("overwrite")
    else:
        writer = writer.mode("overwrite")
    writer.save()

# =========================
# Main
# =========================
def main():
    spark = None
    try:
        spark = (
            SparkSession.builder
            .appName("gold_filter_options_load")
            .master("local[*]")
            .config("spark.jars", PG_JAR)
            .config("spark.driver.extraClassPath", PG_JAR)
            .config("spark.executor.extraClassPath", PG_JAR)
            .config("spark.network.timeout", "120s")
            .config("spark.executor.heartbeatInterval", "10s")
            .config("spark.local.dir", r"D:\spark-tmp")
            .getOrCreate()
        )

        spark._jvm.java.lang.Class.forName("org.postgresql.Driver")

        logger.info("Starting job: gold_filter_options_load")
        logger.info(f"Spark {spark.version} | Target schema: {TARGET_SCHEMA}")

        # Ensure schema
        pg_conn = psycopg2.connect(
            dbname=POSTGRES["db"],
            user=POSTGRES["user"],
            password=POSTGRES["password"],
            host=POSTGRES["host"],
            port=POSTGRES["port"],
        )
        ensure_schema_exists(pg_conn, TARGET_SCHEMA)

        if not os.path.exists(SOURCE_PATH):
            logger.info(f"Source not found: {SOURCE_PATH}")
            return

        df = spark.read.parquet(SOURCE_PATH)
        if df_is_empty(df):
            logger.info("No rows to process in Parquet source.")
            return

        logger.info(f"Writing filter_options → {TARGET_SCHEMA}.{TARGET_TABLE}")
        write_to_postgres(df, TARGET_SCHEMA, TARGET_TABLE)

        create_filter_options_indexes(pg_conn, TARGET_SCHEMA, TARGET_TABLE)
        pg_conn.close()

        logger.info("Filter options loading job completed successfully!")

    except Exception as e:
        logger.exception(f"Job failed: {e}")
        raise
    finally:
        if spark:
            spark.stop()
        logger.info("Job finished.")

if __name__ == "__main__":
    main()
