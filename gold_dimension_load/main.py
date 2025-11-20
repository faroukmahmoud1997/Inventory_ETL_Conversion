# gold_dimension_load.py
#!/usr/bin/env python3
import os
import sys
import re
import logging
import psycopg2
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import (
    PostgresConfig,
    SparkConfig,
    LOG_BASE_DIR,
    ensure_directory,
    SILVER_PART_DIMENSIONS_OUTPUT,
)
from common_utils import create_spark_session

# =========================
# Logging
# =========================
LOG_DIR = ensure_directory(LOG_BASE_DIR / "gold_dimension_load")
LOG_FILE = LOG_DIR / "gold_dimension_load.log"

logger = logging.getLogger("gold_dimension_load")
logger.setLevel(logging.INFO)
_fmt = logging.Formatter("%(message)s")
if not logger.handlers:
    fh = logging.FileHandler(str(LOG_FILE), mode="a", encoding="utf-8")
    ch = logging.StreamHandler(sys.stdout)
    fh.setFormatter(_fmt)
    ch.setFormatter(_fmt)
    logger.addHandler(fh)
    logger.addHandler(ch)

# =========================
# Config
# =========================
# Parquet sources produced earlier by your Spark dimension builder
DIM_SOURCES = {
    "grade":        str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_grade"),
    "package":      str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_package"),
    "manufacturer": str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_manufacturer"),
    "pl":           str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_pl"),
    "commodity":    str(SILVER_PART_DIMENSIONS_OUTPUT / "dim_commodity"),  # has level/parent_id as well
}

# PostgreSQL connection
POSTGRES = PostgresConfig.to_dict()
PG_JDBC_URL = PostgresConfig.get_jdbc_url()
PG_DRIVER = "org.postgresql.Driver"

RUN_ID = "latest"                      # same convention you used
TARGET_SCHEMA = PostgresConfig.SCHEMA
BATCH_SIZE = "5000"
OVERWRITE_TRUNCATE = True              # mode=overwrite + truncate=true

# =========================
# Helpers
# =========================
def df_is_empty(df: DataFrame) -> bool:
    try:
        return df.isEmpty()  # Spark >= 3.3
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

def create_dimension_indexes(pg_conn, schema_name: str, table_name: str):
    """
    Add PK on (id) and index on (name); idempotent. Works for commodity too (has 'name').
    """
    schema_name = _safe_ident(schema_name)
    table_name = _safe_ident(table_name)
    full_table = f"{schema_name}.{table_name}"
    pk_name = f"pk_{table_name}_id"
    idx_name = f"idx_{table_name}_name"

    do_block = f"""
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint c
            WHERE c.conname = '{pk_name}'
        ) THEN
            EXECUTE 'ALTER TABLE {full_table} ADD CONSTRAINT {pk_name} PRIMARY KEY (id)';
        END IF;
    END$$;
    """
    with pg_conn.cursor() as cur:
        cur.execute(do_block)
        # If a particular dim lacks 'name', this will throw — that's fine; we log and continue.
        try:
            cur.execute(f"CREATE INDEX IF NOT EXISTS {idx_name} ON {full_table} (name);")
        except Exception as ie:
            logger.warning(f"Index on (name) skipped for {full_table}: {ie}")
    pg_conn.commit()

def write_dim_to_postgres(df: DataFrame, schema_name: str, table_name: str):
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
    processed = []

    try:
        # Spark with JDBC support
        spark = create_spark_session("gold_dimension_load", include_jdbc=True)
        # Optional sanity check: ensure the driver class is visible
        spark._jvm.java.lang.Class.forName("org.postgresql.Driver")

        logger.info("Starting job: gold_dimension_load")
        logger.info(f"Spark {spark.version} | Target schema: {TARGET_SCHEMA}")

        # Ensure schema exists (before first write)
        pg_conn = psycopg2.connect(
            dbname=POSTGRES["db"],
            user=POSTGRES["user"],
            password=POSTGRES["password"],
            host=POSTGRES["host"],
            port=POSTGRES["port"],
        )
        ensure_schema_exists(pg_conn, TARGET_SCHEMA)

        # Process each dimension parquet folder
        for dim_name, src_path in DIM_SOURCES.items():
            table_out = f"dim_{dim_name}"

            if not os.path.exists(src_path):
                logger.info(f"Skip {dim_name}: path not found → {src_path}")
                continue

            df = spark.read.parquet(src_path)
            if df_is_empty(df):
                logger.info(f"Skip {dim_name}: no rows in {src_path}")
                continue

            logger.info(f"Writing {dim_name} → {TARGET_SCHEMA}.{table_out}")
            write_dim_to_postgres(df, TARGET_SCHEMA, table_out)

            # Add PK + (best-effort) index on name
            create_dimension_indexes(pg_conn, TARGET_SCHEMA, table_out)
            processed.append(table_out)

        pg_conn.close()

        if processed:
            logger.info(f"Processed dimensions: {processed}")
        else:
            logger.info("No dimensions processed (all missing/empty).")

        logger.info("Dimension loading job completed successfully!")

    except Exception as e:
        logger.exception(f"Job failed: {e}")
        raise
    finally:
        if spark is not None:
            spark.stop()
        logger.info("Job finished.")

if __name__ == "__main__":
    main()
