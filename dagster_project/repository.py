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
    BRONZE_PART_INGEST_DIR,
    BRONZE_PART_PRICE_EVENTS_INGEST_DIR,
    SILVER_PART_DEDUPLICATION_DIR,
    SILVER_PART_VALIDATION_DIR,
    SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR,
    SILVER_PART_DIMENSIONS_CREATION_DIR,
    SILVER_PART_PRICE_EVENTS_CLEANSE_DIR,
    SILVER_HOT_TREND_AGGREGATION_DIR,
    SILVER_FILTER_OPTIONS_CREATION_DIR,
    SILVER_COMMODITY_TREND_AGGREGATION_DIR,
    SILVER_PART_TREND_AGGREGATION_DIR,
    GOLD_COMMODITY_TREND_LOAD_DIR,
    GOLD_DIMENSION_LOAD_DIR,
    GOLD_FILTER_OPTIONS_LOAD_DIR,
    GOLD_PART_LOAD_DIR,
    GOLD_PART_TREND_LOAD_DIR,
    JobSettings,
)


# ----------------------------------------------------------------------------
# Helper to run Python scripts
# ----------------------------------------------------------------------------
# def run_script(path: str):
#     result = subprocess.run(["python", path], capture_output=True, text=True)
#     if result.returncode != 0:
#         raise Exception(f"Script failed: {path}\n{result.stderr}")
#     print(f"✅ Completed: {path}")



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
        print(f"❌ Script failed: {path}\n{result.stderr}")
        raise Exception(f"Script failed: {path}\n{result.stderr}")
    else:
        print(f"✅ Successfully ran script: {path}")
        print(result.stdout)


# ----------------------------------------------------------------------------
# 1️⃣ Bronze Layer
# ----------------------------------------------------------------------------
@op
def bronze_part_ingest_op(): run_script(get_job_script_path(BRONZE_PART_INGEST_DIR))

@job(name="01_bronze_part_ingest_job")
def bronze_part_ingest_job():
    bronze_part_ingest_op()


@op
def bronze_part_price_events_ingest_op(): run_script(get_job_script_path(BRONZE_PART_PRICE_EVENTS_INGEST_DIR))

@job(name="02_bronze_part_price_events_ingest_job")
def bronze_part_price_events_ingest_job():
    bronze_part_price_events_ingest_op()


# ----------------------------------------------------------------------------
# 2️⃣ Silver Layer
# ----------------------------------------------------------------------------
@op
def silver_part_deduplication_op(): run_script(get_job_script_path(SILVER_PART_DEDUPLICATION_DIR))

@job(name="03_silver_part_deduplication_job")
def silver_part_deduplication_job():
    silver_part_deduplication_op()


@op
def silver_part_validation_op(): run_script(get_job_script_path(SILVER_PART_VALIDATION_DIR))

@job(name="04_silver_part_validation_job")
def silver_part_validation_job():
    silver_part_validation_op()


@op
def silver_part_price_events_deduplication_op(): run_script(get_job_script_path(SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR))

@job(name="05_silver_part_price_events_deduplication_job")
def silver_part_price_events_deduplication_job():
    silver_part_price_events_deduplication_op()


@op
def silver_part_dimensions_creation_op(): run_script(get_job_script_path(SILVER_PART_DIMENSIONS_CREATION_DIR))

@job(name="06_silver_part_dimensions_creation_job")
def silver_part_dimensions_creation_job():
    silver_part_dimensions_creation_op()


@op
def silver_part_price_events_cleanse_op(): run_script(get_job_script_path(SILVER_PART_PRICE_EVENTS_CLEANSE_DIR))

@job(name="07_silver_part_price_events_cleanse_job")
def silver_part_price_events_cleanse_job():
    silver_part_price_events_cleanse_op()


@op
def silver_hot_trend_aggregation_op(): run_script(get_job_script_path(SILVER_HOT_TREND_AGGREGATION_DIR))

@job(name="08_silver_hot_trend_aggregation_job")
def silver_hot_trend_aggregation_job():
    silver_hot_trend_aggregation_op()


@op
def silver_filter_options_creation_op(): run_script(get_job_script_path(SILVER_FILTER_OPTIONS_CREATION_DIR))

@job(name="09_silver_filter_options_creation_job")
def silver_filter_options_creation_job():
    silver_filter_options_creation_op()


@op
def silver_commodity_trend_aggregation_op(): run_script(get_job_script_path(SILVER_COMMODITY_TREND_AGGREGATION_DIR))

@job(name="10_silver_commodity_trend_aggregation_job")
def silver_commodity_trend_aggregation_job():
    silver_commodity_trend_aggregation_op()


@op
def silver_part_trend_aggregation_op(): run_script(get_job_script_path(SILVER_PART_TREND_AGGREGATION_DIR))

@job(name="11_silver_part_trend_aggregation_job")
def silver_part_trend_aggregation_job():
    silver_part_trend_aggregation_op()


# ----------------------------------------------------------------------------
# 3️⃣ Gold Layer
# ----------------------------------------------------------------------------
@op
def gold_commodity_trend_load_op(): run_script(get_job_script_path(GOLD_COMMODITY_TREND_LOAD_DIR))

@job(name="12_gold_commodity_trend_load_job")
def gold_commodity_trend_load_job():
    gold_commodity_trend_load_op()


@op
def gold_dimension_load_op(): run_script(get_job_script_path(GOLD_DIMENSION_LOAD_DIR))

@job(name="13_gold_dimension_load_job")
def gold_dimension_load_job():
    gold_dimension_load_op()


@op
def gold_filter_options_load_op(): run_script(get_job_script_path(GOLD_FILTER_OPTIONS_LOAD_DIR))

@job(name="14_gold_filter_options_load_job")
def gold_filter_options_load_job():
    gold_filter_options_load_op()


@op
def gold_part_load_op(): run_script(get_job_script_path(GOLD_PART_LOAD_DIR))

@job(name="15_gold_part_load_job")
def gold_part_load_job():
    gold_part_load_op()


@op
def gold_part_trend_load_op(): run_script(get_job_script_path(GOLD_PART_TREND_LOAD_DIR))

@job(name="16_gold_part_trend_load_job")
def gold_part_trend_load_job():
    gold_part_trend_load_op()


# ----------------------------------------------------------------------------
# 🔁 Sensors (Chaining Sequential Execution)
# ----------------------------------------------------------------------------
def make_success_sensor(prev_job: str, next_job):
    @sensor(
        job=next_job,
        name=f"trigger_{next_job.name}_after_{prev_job}",
        default_status=DefaultSensorStatus.RUNNING,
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
            context.log.info(f"✓ Triggering {next_job.name} after successful {prev_job}")
            yield RunRequest(run_key=f"{prev_job}_{last_run.run_id}", run_config={})
        else:
            # Debug level for waiting status
            context.log.debug(f"Waiting for {prev_job} (current status: {status})")

    return _sensor


# Sequential chain of sensors
after_bronze_ingest = make_success_sensor("01_bronze_part_ingest_job", bronze_part_price_events_ingest_job)
after_bronze_price = make_success_sensor("02_bronze_part_price_events_ingest_job", silver_part_deduplication_job)
after_silver_dedupe = make_success_sensor("03_silver_part_deduplication_job", silver_part_validation_job)
after_silver_validate = make_success_sensor("04_silver_part_validation_job", silver_part_price_events_deduplication_job)
after_price_dedupe = make_success_sensor("05_silver_part_price_events_deduplication_job", silver_part_dimensions_creation_job)
after_dimensions = make_success_sensor("06_silver_part_dimensions_creation_job", silver_part_price_events_cleanse_job)
after_cleanse = make_success_sensor("07_silver_part_price_events_cleanse_job", silver_hot_trend_aggregation_job)
after_hot_trend = make_success_sensor("08_silver_hot_trend_aggregation_job", silver_filter_options_creation_job)
after_filter_creation = make_success_sensor("09_silver_filter_options_creation_job", silver_commodity_trend_aggregation_job)
after_commodity_agg = make_success_sensor("10_silver_commodity_trend_aggregation_job", silver_part_trend_aggregation_job)
after_trend_agg = make_success_sensor("11_silver_part_trend_aggregation_job", gold_commodity_trend_load_job)
after_gold_commodity = make_success_sensor("12_gold_commodity_trend_load_job", gold_dimension_load_job)
after_gold_dimension = make_success_sensor("13_gold_dimension_load_job", gold_filter_options_load_job)
after_gold_filter = make_success_sensor("14_gold_filter_options_load_job", gold_part_load_job)
after_gold_part = make_success_sensor("15_gold_part_load_job", gold_part_trend_load_job)


# ----------------------------------------------------------------------------
# 🕒 Schedule: Start first job daily at 4:00 PM Egypt time
# ----------------------------------------------------------------------------

daily_bronze_schedule = ScheduleDefinition(
    job=bronze_part_ingest_job,
    cron_schedule=JobSettings.SCHEDULE_CRON,
    execution_timezone=JobSettings.SCHEDULE_TIMEZONE,
    default_status=DefaultScheduleStatus.RUNNING,
    run_config={},  # optional but explicit
    description="Start the first job in the ETL chain automatically each day at 4 PM Cairo time.",
)
# daily_bronze_schedule = ScheduleDefinition(
#     job=bronze_part_ingest_job,
#     cron_schedule="*/2 * * * *",  # runs every 2 minutes temporarily
#     execution_timezone="Africa/Cairo",
#     default_status=DefaultScheduleStatus.RUNNING,
# )



# ----------------------------------------------------------------------------
# ✅ Register all definitions
# ----------------------------------------------------------------------------
defs = Definitions(
    jobs=[
        bronze_part_ingest_job,
        bronze_part_price_events_ingest_job,
        silver_part_deduplication_job,
        silver_part_validation_job,
        silver_part_price_events_deduplication_job,
        silver_part_dimensions_creation_job,
        silver_part_price_events_cleanse_job,
        silver_hot_trend_aggregation_job,
        silver_filter_options_creation_job,
        silver_commodity_trend_aggregation_job,
        silver_part_trend_aggregation_job,
        gold_commodity_trend_load_job,
        gold_dimension_load_job,
        gold_filter_options_load_job,
        gold_part_load_job,
        gold_part_trend_load_job,
    ],
    schedules=[daily_bronze_schedule],
    sensors=[
        after_bronze_ingest,
        after_bronze_price,
        after_silver_dedupe,
        after_silver_validate,
        after_price_dedupe,
        after_dimensions,
        after_cleanse,
        after_hot_trend,
        after_filter_creation,
        after_commodity_agg,
        after_trend_agg,
        after_gold_commodity,
        after_gold_dimension,
        after_gold_filter,
        after_gold_part,
    ],
)
