"""
Centralized Configuration for ETL Pipeline

This module provides all configuration settings for the ETL pipeline,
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

# Job directories
BRONZE_PART_INGEST_DIR = PROJECT_ROOT / "bronze_part_ingest"
BRONZE_PART_PRICE_EVENTS_INGEST_DIR = PROJECT_ROOT / "bronze_part_price_events_ingest"
SILVER_PART_DEDUPLICATION_DIR = PROJECT_ROOT / "silver_part_deduplication"
SILVER_PART_VALIDATION_DIR = PROJECT_ROOT / "silver_part_validation"
SILVER_PART_PRICE_EVENTS_DEDUPLICATION_DIR = PROJECT_ROOT / "silver_part_price_events_deduplication"
SILVER_PART_DIMENSIONS_CREATION_DIR = PROJECT_ROOT / "silver_part_dimensions_creation"
SILVER_PART_PRICE_EVENTS_CLEANSE_DIR = PROJECT_ROOT / "silver_part_price_events_cleanse"
SILVER_HOT_TREND_AGGREGATION_DIR = PROJECT_ROOT / "silver_hot_trend_aggregation"
SILVER_FILTER_OPTIONS_CREATION_DIR = PROJECT_ROOT / "silver_filter_options_creation"
SILVER_COMMODITY_TREND_AGGREGATION_DIR = PROJECT_ROOT / "silver_commodity_trend_aggregation"
SILVER_PART_TREND_AGGREGATION_DIR = PROJECT_ROOT / "silver_part_trend_aggregation"
GOLD_COMMODITY_TREND_LOAD_DIR = PROJECT_ROOT / "gold_commodity_trend_load"
GOLD_DIMENSION_LOAD_DIR = PROJECT_ROOT / "gold_dimension_load"
GOLD_FILTER_OPTIONS_LOAD_DIR = PROJECT_ROOT / "gold_filter_options_load"
GOLD_PART_LOAD_DIR = PROJECT_ROOT / "gold_part_load"
GOLD_PART_TREND_LOAD_DIR = PROJECT_ROOT / "gold_part_trend_load"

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

# Silver layer outputs
SILVER_PARTS_DEDUPLICATED_OUTPUT = OUTPUT_BASE_DIR / "silver_parts_deduplicated"
SILVER_PARTS_VALIDATED_OUTPUT = OUTPUT_BASE_DIR / "silver_parts_validated"
SILVER_PART_PRICE_EVENTS_DEDUPLICATED_OUTPUT = OUTPUT_BASE_DIR / "silver_part_price_events_deduplicated"
SILVER_PART_DIMENSIONS_OUTPUT = OUTPUT_BASE_DIR / "silver_part_dimensions"
SILVER_PART_PRICE_EVENTS_CLEANSED_OUTPUT = OUTPUT_BASE_DIR / "silver_part_price_events_cleansed"
SILVER_HOT_TREND_AGGREGATED_OUTPUT = OUTPUT_BASE_DIR / "silver_hot_trend_aggregated"
SILVER_FILTER_OPTIONS_OUTPUT = OUTPUT_BASE_DIR / "silver_filter_options"
SILVER_COMMODITY_TREND_AGGREGATED_OUTPUT = OUTPUT_BASE_DIR / "silver_commodity_trend_aggregated"
SILVER_PART_TREND_AGGREGATED_OUTPUT = OUTPUT_BASE_DIR / "silver_part_trend_aggregated"
SILVER_PARTS_ENRICHED_OUTPUT = OUTPUT_BASE_DIR / "parts_enriched"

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
            "spark.sql.shuffle.partitions": "200",
            # Reduce memory pressure from broadcasts
            "spark.sql.autoBroadcastJoinThreshold": "10485760",  # 10MB
            # Enable compression to reduce memory usage
            "spark.rdd.compress": "true",
            "spark.shuffle.compress": "true",
            "spark.shuffle.spill.compress": "true",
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

    # Check project structure
    required_dirs = [
        BRONZE_PART_INGEST_DIR,
        DAGSTER_PROJECT_DIR,
        GOLD_PART_LOAD_DIR,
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
    'PROJECT_ROOT',
    'OUTPUT_BASE_DIR',
    'LOG_BASE_DIR',
    'PostgresConfig',
    'SparkConfig',
    'JobSettings',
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
