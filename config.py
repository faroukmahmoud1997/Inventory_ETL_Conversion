"""
Centralized Configuration for ETL V2 Pipeline

This module provides all configuration settings for the V2 ETL pipeline,
including paths, database connections, and Spark settings.

Environment variables (set in .env file):
- DB_HOST: PostgreSQL host
- DB_PORT: PostgreSQL port
- DB_NAME: PostgreSQL database name
- DB_USER: PostgreSQL username
- DB_PASSWORD: PostgreSQL password
- DB_SCHEMA: PostgreSQL schema (default: run_latest)
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# CRITICAL FIX: Set HADOOP_HOME for Windows if not already set
# This MUST be set before any Spark operations
if os.name == 'nt':  # Windows
    hadoop_home_from_env = os.getenv('HADOOP_HOME')
    project_hadoop = str(Path(__file__).parent / 'hadoop')

    if not hadoop_home_from_env:
        # Set HADOOP_HOME to project hadoop directory
        os.environ['HADOOP_HOME'] = project_hadoop
        print(f"[CONFIG] Set HADOOP_HOME to: {project_hadoop}")
    else:
        os.environ['HADOOP_HOME'] = hadoop_home_from_env
        print(f"[CONFIG] HADOOP_HOME already set to: {hadoop_home_from_env}")

    # Add Hadoop bin directory to PATH so Java can find the DLLs
    hadoop_bin = os.path.join(os.environ['HADOOP_HOME'], 'bin')
    if hadoop_bin not in os.environ.get('PATH', ''):
        os.environ['PATH'] = f"{hadoop_bin};{os.environ.get('PATH', '')}"
        print(f"[CONFIG] Added Hadoop bin to PATH: {hadoop_bin}")

# =============================================================================
# Project Paths
# =============================================================================

# Get the project root directory (where this config.py file is located)
PROJECT_ROOT = Path(__file__).parent.absolute()

# =============================================================================
# V2 Job Directories (13 jobs total)
# =============================================================================

# Bronze Layer (2 jobs)
BRONZE_PART_INGEST_DIR = PROJECT_ROOT / "bronze_part_ingest"
BRONZE_PART_PRICE_EVENTS_INGEST_DIR = PROJECT_ROOT / "bronze_part_price_events_ingest"

# Silver Layer - Base (5 jobs)
SILVER_PART_DEDUPLICATION_DIR = PROJECT_ROOT / "silver_part_deduplication"
SILVER_PART_VALIDATION_DIR = PROJECT_ROOT / "silver_part_validation"
SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR = PROJECT_ROOT / "silver_part_price_events_deduplication"
SILVER_PART_DIMENSIONS_CREATION_DIR = PROJECT_ROOT / "silver_part_dimensions_creation"
SILVER_PART_PRICE_EVENTS_CLEANSE_DIR = PROJECT_ROOT / "silver_part_price_events_cleanse"

# Silver Layer - V2 Aggregation (4 jobs)
SILVER_V2_SELLER_SKU_TREND_AGGREGATION_DIR = PROJECT_ROOT / "silver_v2_seller_sku_trend_aggregation"
SILVER_V2_PART_SELLER_TREND_BACKFILL_DIR = PROJECT_ROOT / "silver_v2_part_seller_trend_backfill"
SILVER_V2_PART_AGGREGATION_FROM_SELLER_DIR = PROJECT_ROOT / "silver_v2_part_aggregation_from_seller"
SILVER_V2_COMMODITY_TREND_AGGREGATION_DIR = PROJECT_ROOT / "silver_v2_commodity_trend_aggregation"

# Gold Layer - V2 (6 jobs)
GOLD_V2_DIMENSION_LOAD_DIR = PROJECT_ROOT / "gold_v2_dimension_load"
GOLD_V2_PART_LOAD_DIR = PROJECT_ROOT / "gold_v2_part_load"
GOLD_V2_PART_TREND_LOAD_DIR = PROJECT_ROOT / "gold_v2_part_trend_load"
GOLD_V2_PART_SELLER_TREND_LOAD_DIR = PROJECT_ROOT / "gold_v2_part_seller_trend_load"
GOLD_V2_COMMODITY_TREND_LOAD_DIR = PROJECT_ROOT / "gold_v2_commodity_trend_load"
GOLD_V2_FILTER_OPTIONS_LOAD_DIR = PROJECT_ROOT / "gold_v2_filter_options_load"

# Shared utilities directory
SHARED_DIR = PROJECT_ROOT / "shared"

# Dagster directories
DAGSTER_HOME_DIR = PROJECT_ROOT / "dagster_home"
DAGSTER_PROJECT_DIR = PROJECT_ROOT / "dagster_project"

# =============================================================================
# Data Storage Paths
# =============================================================================

# Base output directory for Parquet files
# Can be overridden with ETL_OUTPUT_DIR environment variable
# Default: repo_root/data/parquet (cross-platform)
OUTPUT_BASE_DIR = Path(os.getenv("ETL_OUTPUT_DIR", str(PROJECT_ROOT / "data" / "parquet")))

# Bronze layer outputs
BRONZE_PART_INGEST_OUTPUT = OUTPUT_BASE_DIR / "bronze_part_ingest"
BRONZE_PART_PRICE_EVENTS_INGEST_OUTPUT = OUTPUT_BASE_DIR / "bronze_part_price_events_ingest"

# Silver layer outputs - Base
SILVER_PARTS_DEDUPLICATED_OUTPUT = OUTPUT_BASE_DIR / "silver_parts_deduplicated"
SILVER_PARTS_VALIDATED_OUTPUT = OUTPUT_BASE_DIR / "silver_parts_validated"
SILVER_PART_PRICE_EVENTS_DEDUPLICATED_OUTPUT = OUTPUT_BASE_DIR / "silver_part_price_events_deduplicated"
SILVER_PART_DIMENSIONS_OUTPUT = OUTPUT_BASE_DIR / "silver_part_dimensions"
SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT = OUTPUT_BASE_DIR / "silver_part_price_events_cleansed"
SILVER_PARTS_ENRICHED_OUTPUT = OUTPUT_BASE_DIR / "parts_enriched"

# Silver layer outputs - V2 (seller-level aggregation pipeline)
SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_seller_sku_weekly"
SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_seller_sku_monthly"
SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_BACKFILLED_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_seller_sku_weekly_backfilled"
SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_BACKFILLED_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_seller_sku_monthly_backfilled"
SILVER_V2_PART_TRENDS_SELLER_WEEKLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_seller_weekly"
SILVER_V2_PART_TRENDS_SELLER_MONTHLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_seller_monthly"
SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_weekly"
SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_part_trends_monthly"
SILVER_V2_COMMODITY_TRENDS_WEEKLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_commodity_trends_weekly"
SILVER_V2_COMMODITY_TRENDS_MONTHLY_OUTPUT = OUTPUT_BASE_DIR / "silver_v2_commodity_trends_monthly"

# CSV staging directory for large PostgreSQL loads
CSV_STAGING_DIR = OUTPUT_BASE_DIR / "csv_staging"

# Log directory
# Can be overridden with ETL_LOG_DIR environment variable
# Default: repo_root/logs (cross-platform)
LOG_BASE_DIR = Path(os.getenv("ETL_LOG_DIR", str(PROJECT_ROOT / "logs")))

# =============================================================================
# PostgreSQL Configuration
# =============================================================================

class PostgresConfig:
    """PostgreSQL database configuration from environment variables"""

    HOST = os.getenv("DB_HOST", "192.168.7.35")
    PORT = os.getenv("DB_PORT", "5432")
    DATABASE = os.getenv("DB_NAME", "AWS_Inventory")
    USER = os.getenv("DB_USER", "swdev")
    PASSWORD = os.getenv("DB_PASSWORD", "swdev")
    SCHEMA = os.getenv("DB_SCHEMA", "run_latest")

    @classmethod
    def to_dict(cls):
        """Convert to dictionary format for legacy code compatibility"""
        return {
            "host": cls.HOST,
            "port": cls.PORT,
            "db": cls.DATABASE,
            "user": cls.USER,
            "password": cls.PASSWORD,
            "url": f"postgresql://{cls.USER}:{cls.PASSWORD}@{cls.HOST}:{cls.PORT}/{cls.DATABASE}",
        }

    @classmethod
    def get_jdbc_url(cls):
        """Get JDBC connection URL"""
        return f"jdbc:postgresql://{cls.HOST}:{cls.PORT}/{cls.DATABASE}"

    @classmethod
    def get_connection_properties(cls):
        """Get JDBC connection properties"""
        return {
            "user": cls.USER,
            "password": cls.PASSWORD,
            "driver": "org.postgresql.Driver"
        }

# =============================================================================
# Spark Configuration
# =============================================================================

class SparkConfig:
    """Spark configuration settings"""

    # PostgreSQL JDBC driver path
    # Can be overridden with POSTGRES_JDBC_JAR environment variable
    # Default: repo_root/libs/postgresql-42.7.7.jar (cross-platform)
    POSTGRES_JDBC_JAR = Path(os.getenv("POSTGRES_JDBC_JAR", str(PROJECT_ROOT / "libs" / "postgresql-42.7.7.jar")))

    # Master configuration
    MASTER = os.getenv("SPARK_MASTER", "local[*]")

    # Memory settings
    DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "8g")
    EXECUTOR_MEMORY = os.getenv("SPARK_EXECUTOR_MEMORY", "8g")
    MEMORY_FRACTION = os.getenv("SPARK_MEMORY_FRACTION", "0.8")
    MEMORY_STORAGE_FRACTION = os.getenv("SPARK_MEMORY_STORAGE_FRACTION", "0.3")

    @classmethod
    def get_common_config(cls):
        """Get common Spark configuration for all jobs"""
        config = {
            "spark.sql.files.ignoreCorruptFiles": "true",
            "spark.hadoop.fs.native.lib": "false",
            # Windows-specific Hadoop workarounds
            "spark.hadoop.io.native.lib.available": "false",
            "spark.sql.execution.arrow.pyspark.enabled": "false",
            # Disable checksum filesystem to avoid native calls
            "spark.hadoop.fs.file.impl": "org.apache.hadoop.fs.RawLocalFileSystem",
            # Disable Hadoop file permissions checking (reduces overhead)
            "spark.hadoop.dfs.permissions.enabled": "false",
            "spark.hadoop.fs.permissions.umask-mode": "000",
            # Progress tracking
            "spark.ui.showConsoleProgress": "true",
            # Memory management
            "spark.driver.memory": cls.DRIVER_MEMORY,
            "spark.executor.memory": cls.EXECUTOR_MEMORY,
            "spark.memory.fraction": cls.MEMORY_FRACTION,
            "spark.memory.storageFraction": cls.MEMORY_STORAGE_FRACTION,
            # Large dataset optimizations
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",  # Handle skewed joins
            "spark.sql.shuffle.partitions": "400",  # More partitions for 130M rows
            # Reduce memory pressure from broadcasts
            "spark.sql.autoBroadcastJoinThreshold": "10485760",  # 10MB
            # Enable compression to reduce memory usage
            "spark.rdd.compress": "true",
            "spark.shuffle.compress": "true",
            "spark.shuffle.spill.compress": "true",
            # Window function memory optimizations
            "spark.sql.windowExec.buffer.spill.threshold": "131072",  # Spill window buffers sooner
            "spark.sql.files.maxPartitionBytes": "67108864",  # 64MB per partition
            # Python worker settings for stability
            "spark.python.worker.memory": "1g",
            "spark.python.worker.reuse": "true",
            # Disk spill settings
            "spark.memory.offHeap.enabled": "true",
            "spark.memory.offHeap.size": "4g",  # Off-heap for large datasets
        }

        # Additional Windows-specific configuration if HADOOP_HOME not set
        if os.name == 'nt' and not os.getenv('HADOOP_HOME'):
            import warnings
            warnings.warn(
                "HADOOP_HOME not set on Windows. Hadoop native library errors may occur. "
                "See WINDOWS_HADOOP_SETUP.md for solutions.",
                UserWarning
            )

        return config

    @classmethod
    def get_jdbc_config(cls):
        """Get Spark configuration with JDBC driver"""
        jar_path = str(cls.POSTGRES_JDBC_JAR)
        return {
            **cls.get_common_config(),
            "spark.jars": jar_path,
            "spark.driver.extraClassPath": jar_path,
            "spark.executor.extraClassPath": jar_path,
        }

# =============================================================================
# Job Settings
# =============================================================================

class JobSettings:
    """General job settings"""

    # Source system identifier
    SOURCE_SYSTEM = os.getenv("SOURCE_SYSTEM", "csv_upload")

    # Default run ID (can be overridden by individual jobs)
    DEFAULT_RUN_ID = os.getenv("RUN_ID", "")

    # Schedule timezone
    SCHEDULE_TIMEZONE = os.getenv("SCHEDULE_TIMEZONE", "Africa/Cairo")

    # Schedule cron (4:00 PM Cairo time)
    SCHEDULE_CRON = os.getenv("SCHEDULE_CRON", "10 13 * * *")

# =============================================================================
# V2 Backfill Configuration
# =============================================================================

class BackfillConfig:
    """Configuration for V2 gap backfilling (forward-fill interpolation)"""

    # Maximum gap sizes for backfilling
    # Gaps larger than these will NOT be filled (prevents extrapolation too far)
    MAX_GAP_SIZE_WEEKS = int(os.getenv("BACKFILL_MAX_GAP_WEEKS", "6"))
    MAX_GAP_SIZE_MONTHS = int(os.getenv("BACKFILL_MAX_GAP_MONTHS", "3"))

    # Enable/disable backfilling (useful for testing)
    ENABLE_BACKFILLING = os.getenv("BACKFILL_ENABLED", "true").lower() == "true"

    @classmethod
    def get_config(cls) -> dict:
        """Get backfill configuration as dictionary"""
        return {
            "max_gap_size_weeks": cls.MAX_GAP_SIZE_WEEKS,
            "max_gap_size_months": cls.MAX_GAP_SIZE_MONTHS,
            "enabled": cls.ENABLE_BACKFILLING,
        }

# =============================================================================
# V2 PostgreSQL Load Configuration
# =============================================================================

class PostgresLoadConfig:
    """Configuration for PostgreSQL loading strategies (V2)"""

    # Row count threshold for switching from JDBC to CSV/COPY
    # Datasets larger than this will use CSV export + PostgreSQL COPY
    CSV_COPY_THRESHOLD_ROWS = int(os.getenv("CSV_COPY_THRESHOLD", "5000000"))  # 5M default for local

    # Number of CSV partitions to create for export
    CSV_PARTITION_COUNT = int(os.getenv("CSV_PARTITION_COUNT", "10"))

    # Retention settings for weekly trend data (rolling window)
    WEEKLY_RETENTION_WEEKS = int(os.getenv("WEEKLY_RETENTION_WEEKS", "26"))

    # Batch size for JDBC writes
    JDBC_BATCH_SIZE = int(os.getenv("JDBC_BATCH_SIZE", "10000"))

    @classmethod
    def get_config(cls) -> dict:
        """Get PostgreSQL load configuration as dictionary"""
        return {
            "csv_copy_threshold_rows": cls.CSV_COPY_THRESHOLD_ROWS,
            "csv_partition_count": cls.CSV_PARTITION_COUNT,
            "weekly_retention_weeks": cls.WEEKLY_RETENTION_WEEKS,
            "jdbc_batch_size": cls.JDBC_BATCH_SIZE,
        }

# =============================================================================
# V2 Pipeline Feature Flags
# =============================================================================

class V2PipelineConfig:
    """Feature flags for V2 pipeline (allows gradual rollout)"""

    # Enable V2 pipeline (when False, uses V1 pipeline)
    USE_V2_PIPELINE = os.getenv("USE_V2_PIPELINE", "true").lower() == "true"

    # Enable V2 backfilling (can be disabled for testing)
    USE_V2_BACKFILL = os.getenv("USE_V2_BACKFILL", "true").lower() == "true"

    # Enable CSV/COPY loading for large datasets
    USE_CSV_COPY_LOADING = os.getenv("USE_CSV_COPY_LOADING", "true").lower() == "true"

    @classmethod
    def is_v2_enabled(cls) -> bool:
        """Check if V2 pipeline is enabled"""
        return cls.USE_V2_PIPELINE

# =============================================================================
# Helper Functions
# =============================================================================

def ensure_directory(path: Path) -> Path:
    """Ensure directory exists, create if it doesn't"""
    path.mkdir(parents=True, exist_ok=True)
    return path

def get_job_script_path(job_dir: Path) -> str:
    """Get the main.py script path for a job directory"""
    return str(job_dir / "main.py")

# =============================================================================
# Validation
# =============================================================================

def validate_config():
    """Validate that required configuration is present"""
    errors = []
    warnings = []

    # Check PostgreSQL JDBC driver exists (warning only, not required for Bronze/Silver jobs)
    if not SparkConfig.POSTGRES_JDBC_JAR.exists():
        warnings.append(f"PostgreSQL JDBC driver not found at: {SparkConfig.POSTGRES_JDBC_JAR}")
        warnings.append("  This is only required for Gold layer jobs that load to PostgreSQL")

    # Check database password is set
    if PostgresConfig.PASSWORD == "swdev":
        warnings.append("Using default database password. Set DB_PASSWORD environment variable for production.")

    # Check project structure - only check critical directories
    required_dirs = [
        BRONZE_PART_INGEST_DIR,
        DAGSTER_PROJECT_DIR,
    ]

    for dir_path in required_dirs:
        if not dir_path.exists():
            errors.append(f"Required directory not found: {dir_path}")

    # Print warnings
    if warnings:
        print("Configuration warnings:")
        for warning in warnings:
            print(f"  - {warning}")

    # Raise errors only if critical issues found
    if errors:
        raise ValueError(f"Configuration validation failed:\n" + "\n".join(f"  - {e}" for e in errors))

    return True

# =============================================================================
# Export All Configuration
# =============================================================================

__all__ = [
    # Core paths
    'PROJECT_ROOT',
    'OUTPUT_BASE_DIR',
    'LOG_BASE_DIR',
    'SHARED_DIR',
    'CSV_STAGING_DIR',

    # Job directories - Bronze
    'BRONZE_PART_INGEST_DIR',
    'BRONZE_PART_PRICE_EVENTS_INGEST_DIR',

    # Job directories - Silver Base
    'SILVER_PART_DEDUPLICATION_DIR',
    'SILVER_PART_VALIDATION_DIR',
    'SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR',
    'SILVER_PART_DIMENSIONS_CREATION_DIR',
    'SILVER_PART_PRICE_EVENTS_CLEANSE_DIR',

    # Job directories - Silver V2
    'SILVER_V2_SELLER_SKU_TREND_AGGREGATION_DIR',
    'SILVER_V2_PART_SELLER_TREND_BACKFILL_DIR',
    'SILVER_V2_PART_AGGREGATION_FROM_SELLER_DIR',
    'SILVER_V2_COMMODITY_TREND_AGGREGATION_DIR',

    # Job directories - Gold V2
    'GOLD_V2_DIMENSION_LOAD_DIR',
    'GOLD_V2_PART_LOAD_DIR',
    'GOLD_V2_PART_TREND_LOAD_DIR',
    'GOLD_V2_PART_SELLER_TREND_LOAD_DIR',
    'GOLD_V2_COMMODITY_TREND_LOAD_DIR',
    'GOLD_V2_FILTER_OPTIONS_LOAD_DIR',

    # Output paths - Bronze
    'BRONZE_PART_INGEST_OUTPUT',
    'BRONZE_PART_PRICE_EVENTS_INGEST_OUTPUT',

    # Output paths - Silver Base
    'SILVER_PARTS_DEDUPLICATED_OUTPUT',
    'SILVER_PARTS_VALIDATED_OUTPUT',
    'SILVER_PART_PRICE_EVENTS_DEDUPLICATED_OUTPUT',
    'SILVER_PART_DIMENSIONS_OUTPUT',
    'SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT',
    'SILVER_PARTS_ENRICHED_OUTPUT',

    # Output paths - Silver V2
    'SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_OUTPUT',
    'SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_OUTPUT',
    'SILVER_V2_PART_TRENDS_SELLER_SKU_WEEKLY_BACKFILLED_OUTPUT',
    'SILVER_V2_PART_TRENDS_SELLER_SKU_MONTHLY_BACKFILLED_OUTPUT',
    'SILVER_V2_PART_TRENDS_SELLER_WEEKLY_OUTPUT',
    'SILVER_V2_PART_TRENDS_SELLER_MONTHLY_OUTPUT',
    'SILVER_V2_PART_TRENDS_WEEKLY_OUTPUT',
    'SILVER_V2_PART_TRENDS_MONTHLY_OUTPUT',
    'SILVER_V2_COMMODITY_TRENDS_WEEKLY_OUTPUT',
    'SILVER_V2_COMMODITY_TRENDS_MONTHLY_OUTPUT',

    # Configuration classes
    'PostgresConfig',
    'SparkConfig',
    'JobSettings',
    'BackfillConfig',
    'PostgresLoadConfig',
    'V2PipelineConfig',

    # Helper functions
    'ensure_directory',
    'get_job_script_path',
    'validate_config',
]

# Run validation on import (can be disabled by setting SKIP_CONFIG_VALIDATION=1)
if not os.getenv("SKIP_CONFIG_VALIDATION"):
    try:
        validate_config()
        print("[OK] Configuration validated successfully")
    except ValueError as e:
        print(f"[ERROR] Configuration validation failed: {e}")
        print("Set SKIP_CONFIG_VALIDATION=1 to skip validation")
    except Exception as e:
        print(f"[ERROR] Configuration validation error: {e}")
