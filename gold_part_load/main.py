# gold_part_load.py
#!/usr/bin/env python3
import os
import sys
import re
import logging
import psycopg2
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    PostgresConfig,
    SparkConfig,
    SILVER_PARTS_ENRICHED_OUTPUT,
    LOG_BASE_DIR,
    ensure_directory,
)
from common_utils import create_spark_session

# =========================
# Logging
# =========================
LOG_DIR = ensure_directory(LOG_BASE_DIR / "gold_part_load")
LOG_FILE = LOG_DIR / "gold_part_load.log"

logger = logging.getLogger("gold_part_load")
logger.setLevel(logging.INFO)

_formatter = logging.Formatter("%(message)s")
if not logger.handlers:
    fh = logging.FileHandler(str(LOG_FILE), mode="a", encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    fh.setFormatter(_formatter)
    ch.setFormatter(_formatter)
    logger.addHandler(fh)
    logger.addHandler(ch)

# =========================
# Config
# =========================
JOB_NAME = "gold_part_load"
INPUT_DIR = str(SILVER_PARTS_ENRICHED_OUTPUT)

# Use centralized PostgreSQL configuration
POSTGRES = PostgresConfig.to_dict()
PG_JDBC_URL = PostgresConfig.get_jdbc_url()
PG_DRIVER = "org.postgresql.Driver"

TARGET_SCHEMA = PostgresConfig.SCHEMA
TARGET_TABLE = "part"  # final table name in Postgres

DESIRED_COLS = [
    "part_id", "part_number", "commodity_id", "subcommodity_id", "subsubcommodity_id",
    "pl_id", "manufacturer_id", "grade_id", "package_id",
    "end_of_life", "introduction_year", "life_cycle_status",
]

# =========================
# Helpers
# =========================
def df_is_empty(df: DataFrame) -> bool:
    try:
        return df.isEmpty()  # Spark 3.3+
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

def create_pk_and_index(pg_conn, schema_name: str, table_name: str):
    """Idempotently add PK & index on part_id."""
    schema_name = _safe_ident(schema_name)
    table_name = _safe_ident(table_name)
    pk_name = f"pk_{table_name}_part_id"
    idx_name = f"idx_{table_name}_part_id"

    do_block = f"""
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conrelid = '{schema_name}.{table_name}'::regclass
              AND contype = 'p'
        ) THEN
            EXECUTE format('ALTER TABLE %I.%I ADD CONSTRAINT %I PRIMARY KEY (part_id)',
                           '{schema_name}', '{table_name}', '{pk_name}');
        END IF;
    END$$;
    """
    with pg_conn.cursor() as cur:
        cur.execute(do_block)
        cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {schema_name}.{table_name} (part_id);")
    pg_conn.commit()

def transform_parts_data(df: DataFrame) -> DataFrame:
    available = [c for c in DESIRED_COLS if c in df.columns]
    out = df.select(*available) if available else df
    return out.withColumn("processing_timestamp", F.current_timestamp())

# =========================
# Main
# =========================
def main():
    spark = None
    try:
        # Use centralized Spark configuration with JDBC driver
        spark = create_spark_session("gold_part_load", include_jdbc=True)
        logger.info(f"Starting job: {JOB_NAME} | Spark {spark.version}")
        logger.info(f"Input: {INPUT_DIR}")

        if not os.path.exists(INPUT_DIR):
            logger.info("Input folder does not exist; exiting.")
            return

        df = spark.read.parquet(INPUT_DIR)
        if df_is_empty(df):
            logger.info("No data in parts_enriched; exiting.")
            return

        logger.info("Transforming columns…")
        out_df = transform_parts_data(df)

        # Ensure schema exists before Spark JDBC write
        logger.info("Ensuring PostgreSQL schema exists…")
        pg_conn = psycopg2.connect(
            dbname=POSTGRES["db"],
            user=POSTGRES["user"],
            password=POSTGRES["password"],
            host=POSTGRES["host"],
            port=POSTGRES["port"],
        )
        ensure_schema_exists(pg_conn, TARGET_SCHEMA)
        pg_conn.close()

        logger.info("Writing to PostgreSQL via JDBC…")
        # Note: truncate=true + overwrite => TRUNCATE existing table instead of DROP/CREATE
        (out_df.write
              .format("jdbc")
              .option("url", PG_JDBC_URL)
              .option("dbtable", f"{_safe_ident(TARGET_SCHEMA)}.{_safe_ident(TARGET_TABLE)}")
              .option("user", POSTGRES["user"])
              .option("password", POSTGRES["password"])
              .option("driver", PG_DRIVER)
              .option("truncate", "true")
              .option("batchsize", "5000")
              .mode("overwrite")
              .save())

        # Create PK + index (idempotent)
        logger.info("Creating PK + index on part_id…")
        pg_conn = psycopg2.connect(
            dbname=POSTGRES["db"],
            user=POSTGRES["user"],
            password=POSTGRES["password"],
            host=POSTGRES["host"],
            port=POSTGRES["port"],
        )
        create_pk_and_index(pg_conn, TARGET_SCHEMA, TARGET_TABLE)
        pg_conn.close()

        logger.info("Part loading job completed successfully!")
    except Exception as e:
        logger.exception(f"Job failed: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("Job finished.")

if __name__ == "__main__":
    main()
