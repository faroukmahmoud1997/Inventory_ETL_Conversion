"""
Dagster Repository for ETL V2 Pipeline

This module defines the Dagster jobs, sensors, and schedules for the V2 ETL pipeline.
The pipeline processes parts and price events through Bronze → Silver → Gold layers.

Job Order (17 jobs total):
01. bronze_part_ingest
02. bronze_part_price_events_ingest
03. silver_part_deduplication
04. silver_part_validation
05. silver_part_price_events_deduplication
06. silver_part_dimensions_creation
07. silver_part_price_events_cleanse
08. silver_v2_seller_sku_trend_aggregation
09. silver_v2_part_seller_trend_backfill
10. silver_v2_part_aggregation_from_seller
11. silver_v2_commodity_trend_aggregation
12. gold_v2_dimension_load
13. gold_v2_part_load
14. gold_v2_part_trend_load
15. gold_v2_part_seller_trend_load
16. gold_v2_commodity_trend_load
17. gold_v2_filter_options_load
"""

import os
import sys
import logging
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables from .env file
# Find .env in project root (one level up from dagster_project)
env_path = Path(__file__).parent.parent / '.env'
load_dotenv(env_path)

# Debug: Verify .env was loaded
print(f"[DEBUG] Loaded .env from: {env_path}")
print(f"[DEBUG] HADOOP_HOME from .env: {os.getenv('HADOOP_HOME')}")
print(f"[DEBUG] SPARK_DRIVER_MEMORY from .env: {os.getenv('SPARK_DRIVER_MEMORY')}")

# Suppress noisy Dagster daemon logs BEFORE importing Dagster
logging.getLogger('dagster.daemon.SensorDaemon').setLevel(logging.WARNING)
logging.getLogger('dagster.daemon.SchedulerDaemon').setLevel(logging.WARNING)
logging.getLogger('dagster.daemon').setLevel(logging.WARNING)

# Add project root to path to import config
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dagster import (
    job,
    op,
    Definitions,
    RunRequest,
    sensor,
    SensorEvaluationContext,
    DefaultSensorStatus,
    ScheduleDefinition,
    DefaultScheduleStatus,
)
import subprocess
from config import (
    get_job_script_path,
    # Bronze Layer
    BRONZE_PART_INGEST_DIR,
    BRONZE_PART_PRICE_EVENTS_INGEST_DIR,
    # Silver Layer - Base
    SILVER_PART_DEDUPLICATION_DIR,
    SILVER_PART_VALIDATION_DIR,
    SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR,
    SILVER_PART_DIMENSIONS_CREATION_DIR,
    SILVER_PART_PRICE_EVENTS_CLEANSE_DIR,
    # Silver Layer - V2
    SILVER_V2_SELLER_SKU_TREND_AGGREGATION_DIR,
    SILVER_V2_PART_SELLER_TREND_BACKFILL_DIR,
    SILVER_V2_PART_AGGREGATION_FROM_SELLER_DIR,
    SILVER_V2_COMMODITY_TREND_AGGREGATION_DIR,
    # Gold Layer - V2
    GOLD_V2_DIMENSION_LOAD_DIR,
    GOLD_V2_PART_LOAD_DIR,
    GOLD_V2_PART_TREND_LOAD_DIR,
    GOLD_V2_PART_SELLER_TREND_LOAD_DIR,
    GOLD_V2_COMMODITY_TREND_LOAD_DIR,
    GOLD_V2_FILTER_OPTIONS_LOAD_DIR,
    # Config
    JobSettings,
)


# ----------------------------------------------------------------------------
# Helper to run Python scripts
# ----------------------------------------------------------------------------
def run_script(path: str):
    python_exe = sys.executable  # use the exact Python interpreter Dagster is running with

    # Create environment with all current env vars
    env = os.environ.copy()

    # Explicitly set HADOOP_HOME from .env (critical for Spark on Windows)
    hadoop_home = os.getenv('HADOOP_HOME')
    if hadoop_home:
        env['HADOOP_HOME'] = hadoop_home
        print(f"[DEBUG] Setting HADOOP_HOME={hadoop_home}")
    else:
        print("[WARNING] HADOOP_HOME not found in environment!")

    # Debug: Show key environment variables
    print(f"[DEBUG] SPARK_DRIVER_MEMORY={env.get('SPARK_DRIVER_MEMORY', 'NOT SET')}")
    print(f"[DEBUG] SPARK_EXECUTOR_MEMORY={env.get('SPARK_EXECUTOR_MEMORY', 'NOT SET')}")

    result = subprocess.run(
        [python_exe, path],
        capture_output=True,
        text=True,
        cwd=os.path.dirname(path),
        env=env  # Pass environment variables to subprocess
    )

    if result.returncode != 0:
        print(f"Script failed: {path}\n{result.stderr}")
        raise Exception(f"Script failed: {path}\n{result.stderr}")
    else:
        print(f"Successfully ran script: {path}")
        print(result.stdout)


# ----------------------------------------------------------------------------
# Bronze Layer (2 jobs)
# ----------------------------------------------------------------------------
@op
def bronze_part_ingest_op():
    run_script(get_job_script_path(BRONZE_PART_INGEST_DIR))


@job(name="01_bronze_part_ingest")
def bronze_part_ingest_job():
    bronze_part_ingest_op()


@op
def bronze_part_price_events_ingest_op():
    run_script(get_job_script_path(BRONZE_PART_PRICE_EVENTS_INGEST_DIR))


@job(name="02_bronze_part_price_events_ingest")
def bronze_part_price_events_ingest_job():
    bronze_part_price_events_ingest_op()


# ----------------------------------------------------------------------------
# Silver Layer - Base (5 jobs)
# ----------------------------------------------------------------------------
@op
def silver_part_deduplication_op():
    run_script(get_job_script_path(SILVER_PART_DEDUPLICATION_DIR))


@job(name="03_silver_part_deduplication")
def silver_part_deduplication_job():
    silver_part_deduplication_op()


@op
def silver_part_validation_op():
    run_script(get_job_script_path(SILVER_PART_VALIDATION_DIR))


@job(name="04_silver_part_validation")
def silver_part_validation_job():
    silver_part_validation_op()


@op
def silver_part_price_events_deduplication_op():
    run_script(get_job_script_path(SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR))


@job(name="05_silver_part_price_events_deduplication")
def silver_part_price_events_deduplication_job():
    silver_part_price_events_deduplication_op()


@op
def silver_part_dimensions_creation_op():
    run_script(get_job_script_path(SILVER_PART_DIMENSIONS_CREATION_DIR))


@job(name="06_silver_part_dimensions_creation")
def silver_part_dimensions_creation_job():
    silver_part_dimensions_creation_op()


@op
def silver_part_price_events_cleanse_op():
    run_script(get_job_script_path(SILVER_PART_PRICE_EVENTS_CLEANSE_DIR))


@job(name="07_silver_part_price_events_cleanse")
def silver_part_price_events_cleanse_job():
    silver_part_price_events_cleanse_op()


# ----------------------------------------------------------------------------
# Silver Layer - V2 Aggregation (4 jobs)
# ----------------------------------------------------------------------------
@op
def silver_v2_seller_sku_trend_aggregation_op():
    run_script(get_job_script_path(SILVER_V2_SELLER_SKU_TREND_AGGREGATION_DIR))


@job(name="08_silver_v2_seller_sku_trend_aggregation")
def silver_v2_seller_sku_trend_aggregation_job():
    silver_v2_seller_sku_trend_aggregation_op()


@op
def silver_v2_part_seller_trend_backfill_op():
    run_script(get_job_script_path(SILVER_V2_PART_SELLER_TREND_BACKFILL_DIR))


@job(name="09_silver_v2_part_seller_trend_backfill")
def silver_v2_part_seller_trend_backfill_job():
    silver_v2_part_seller_trend_backfill_op()


@op
def silver_v2_part_aggregation_from_seller_op():
    run_script(get_job_script_path(SILVER_V2_PART_AGGREGATION_FROM_SELLER_DIR))


@job(name="10_silver_v2_part_aggregation_from_seller")
def silver_v2_part_aggregation_from_seller_job():
    silver_v2_part_aggregation_from_seller_op()


@op
def silver_v2_commodity_trend_aggregation_op():
    run_script(get_job_script_path(SILVER_V2_COMMODITY_TREND_AGGREGATION_DIR))


@job(name="11_silver_v2_commodity_trend_aggregation")
def silver_v2_commodity_trend_aggregation_job():
    silver_v2_commodity_trend_aggregation_op()


# ----------------------------------------------------------------------------
# Gold Layer - V2 (6 jobs)
# ----------------------------------------------------------------------------
@op
def gold_v2_dimension_load_op():
    run_script(get_job_script_path(GOLD_V2_DIMENSION_LOAD_DIR))


@job(name="12_gold_v2_dimension_load")
def gold_v2_dimension_load_job():
    gold_v2_dimension_load_op()


@op
def gold_v2_part_load_op():
    run_script(get_job_script_path(GOLD_V2_PART_LOAD_DIR))


@job(name="13_gold_v2_part_load")
def gold_v2_part_load_job():
    gold_v2_part_load_op()


@op
def gold_v2_part_trend_load_op():
    run_script(get_job_script_path(GOLD_V2_PART_TREND_LOAD_DIR))


@job(name="14_gold_v2_part_trend_load")
def gold_v2_part_trend_load_job():
    gold_v2_part_trend_load_op()


@op
def gold_v2_part_seller_trend_load_op():
    run_script(get_job_script_path(GOLD_V2_PART_SELLER_TREND_LOAD_DIR))


@job(name="15_gold_v2_part_seller_trend_load")
def gold_v2_part_seller_trend_load_job():
    gold_v2_part_seller_trend_load_op()


@op
def gold_v2_commodity_trend_load_op():
    run_script(get_job_script_path(GOLD_V2_COMMODITY_TREND_LOAD_DIR))


@job(name="16_gold_v2_commodity_trend_load")
def gold_v2_commodity_trend_load_job():
    gold_v2_commodity_trend_load_op()


@op
def gold_v2_filter_options_load_op():
    run_script(get_job_script_path(GOLD_V2_FILTER_OPTIONS_LOAD_DIR))


@job(name="17_gold_v2_filter_options_load")
def gold_v2_filter_options_load_job():
    gold_v2_filter_options_load_op()


# ----------------------------------------------------------------------------
# Sensors (Sequential Job Chaining)
# ----------------------------------------------------------------------------
def make_success_sensor(prev_job: str, next_job):
    """
    Create a sensor that triggers next_job when prev_job completes successfully.
    """
    @sensor(
        job=next_job,
        name=f"trigger_{next_job.name}_after_{prev_job}",
        default_status=DefaultSensorStatus.STOPPED,
    )
    def _sensor(context: SensorEvaluationContext):
        # Use debug level for routine status checks to reduce log noise
        context.log.debug(f"Checking {prev_job} status for triggering {next_job.name}")

        # Get all runs (filter manually)
        all_runs = context.instance.get_runs()
        runs = [r for r in all_runs if getattr(r, "job_name", None) == prev_job]

        if not runs:
            context.log.debug(f"No previous runs found for {prev_job}")
            return

        # Safely get start_time
        def get_start_time(run):
            try:
                stats = context.instance.get_run_stats(run.run_id)
                if stats and getattr(stats, "start_time", None):
                    return stats.start_time
            except Exception:
                pass
            return 0

        last_run = sorted(runs, key=get_start_time, reverse=True)[0]
        status = str(last_run.status.value)

        if status == "SUCCESS":
            # Only log at INFO level when actually triggering
            context.log.info(f"Triggering {next_job.name} after successful {prev_job}")
            yield RunRequest(run_key=f"{prev_job}_{last_run.run_id}", run_config={})
        else:
            # Debug level for waiting status
            context.log.debug(f"Waiting for {prev_job} (current status: {status})")

    return _sensor


# Sequential chain of sensors - V2 Pipeline
# Bronze → Silver Base
sensor_02_after_01 = make_success_sensor("01_bronze_part_ingest", bronze_part_price_events_ingest_job)
sensor_03_after_02 = make_success_sensor("02_bronze_part_price_events_ingest", silver_part_deduplication_job)

# Silver Base chain
sensor_04_after_03 = make_success_sensor("03_silver_part_deduplication", silver_part_validation_job)
sensor_05_after_04 = make_success_sensor("04_silver_part_validation", silver_part_price_events_deduplication_job)
sensor_06_after_05 = make_success_sensor("05_silver_part_price_events_deduplication", silver_part_dimensions_creation_job)
sensor_07_after_06 = make_success_sensor("06_silver_part_dimensions_creation", silver_part_price_events_cleanse_job)

# Silver V2 chain
sensor_08_after_07 = make_success_sensor("07_silver_part_price_events_cleanse", silver_v2_seller_sku_trend_aggregation_job)
sensor_09_after_08 = make_success_sensor("08_silver_v2_seller_sku_trend_aggregation", silver_v2_part_seller_trend_backfill_job)
sensor_10_after_09 = make_success_sensor("09_silver_v2_part_seller_trend_backfill", silver_v2_part_aggregation_from_seller_job)
sensor_11_after_10 = make_success_sensor("10_silver_v2_part_aggregation_from_seller", silver_v2_commodity_trend_aggregation_job)

# Gold V2 chain
sensor_12_after_11 = make_success_sensor("11_silver_v2_commodity_trend_aggregation", gold_v2_dimension_load_job)
sensor_13_after_12 = make_success_sensor("12_gold_v2_dimension_load", gold_v2_part_load_job)
sensor_14_after_13 = make_success_sensor("13_gold_v2_part_load", gold_v2_part_trend_load_job)
sensor_15_after_14 = make_success_sensor("14_gold_v2_part_trend_load", gold_v2_part_seller_trend_load_job)
sensor_16_after_15 = make_success_sensor("15_gold_v2_part_seller_trend_load", gold_v2_commodity_trend_load_job)
sensor_17_after_16 = make_success_sensor("16_gold_v2_commodity_trend_load", gold_v2_filter_options_load_job)


# ----------------------------------------------------------------------------
# Schedule: Start first job daily
# ----------------------------------------------------------------------------
daily_bronze_schedule = ScheduleDefinition(
    job=bronze_part_ingest_job,
    cron_schedule=JobSettings.SCHEDULE_CRON,
    execution_timezone=JobSettings.SCHEDULE_TIMEZONE,
    default_status=DefaultScheduleStatus.STOPPED,
    run_config={},
    description="Start the ETL V2 pipeline daily. Triggers job 01, which chains through all 17 jobs.",
)


# ----------------------------------------------------------------------------
# Register all definitions
# ----------------------------------------------------------------------------
defs = Definitions(
    jobs=[
        # Bronze Layer
        bronze_part_ingest_job,
        bronze_part_price_events_ingest_job,
        # Silver Layer - Base
        silver_part_deduplication_job,
        silver_part_validation_job,
        silver_part_price_events_deduplication_job,
        silver_part_dimensions_creation_job,
        silver_part_price_events_cleanse_job,
        # Silver Layer - V2
        silver_v2_seller_sku_trend_aggregation_job,
        silver_v2_part_seller_trend_backfill_job,
        silver_v2_part_aggregation_from_seller_job,
        silver_v2_commodity_trend_aggregation_job,
        # Gold Layer - V2
        gold_v2_dimension_load_job,
        gold_v2_part_load_job,
        gold_v2_part_trend_load_job,
        gold_v2_part_seller_trend_load_job,
        gold_v2_commodity_trend_load_job,
        gold_v2_filter_options_load_job,
    ],
    schedules=[daily_bronze_schedule],
    sensors=[
        sensor_02_after_01,
        sensor_03_after_02,
        sensor_04_after_03,
        sensor_05_after_04,
        sensor_06_after_05,
        sensor_07_after_06,
        sensor_08_after_07,
        sensor_09_after_08,
        sensor_10_after_09,
        sensor_11_after_10,
        sensor_12_after_11,
        sensor_13_after_12,
        sensor_14_after_13,
        sensor_15_after_14,
        sensor_16_after_15,
        sensor_17_after_16,
    ],
)
