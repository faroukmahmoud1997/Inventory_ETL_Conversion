"""
Dagster project initialization with custom logging configuration.
"""
import os
import logging
from pathlib import Path

# Configure logging to reduce Dagster daemon verbosity
# This runs when the module is imported by Dagster

# Get the project root directory
PROJECT_ROOT = Path(__file__).parent.parent

# Suppress noisy Dagster daemon logs
logging.getLogger('dagster.daemon.SensorDaemon').setLevel(logging.WARNING)
logging.getLogger('dagster.daemon.SchedulerDaemon').setLevel(logging.WARNING)
logging.getLogger('dagster.daemon').setLevel(logging.WARNING)

# Keep important Dagster logs
logging.getLogger('dagster').setLevel(logging.INFO)
