"""
Shared Utilities for V2 ETL Pipeline

This package provides utility functions for:
- Gap backfilling (forward-fill interpolation)
- Partition management (replacing Iceberg dynamic partition overwrite)
- PostgreSQL COPY loading (for large datasets)
"""

from .backfill_utils import (
    backfill_gaps_weekly,
    backfill_gaps_monthly,
    generate_date_dimension,
)

from .partition_utils import (
    write_with_partition_overwrite,
    get_affected_partitions,
    delete_partition_directories,
)

from .postgres_copy_utils import (
    load_large_dataset,
    export_to_csv,
    load_csv_with_copy,
    apply_retention_policy,
)

__all__ = [
    # Backfill utilities
    'backfill_gaps_weekly',
    'backfill_gaps_monthly',
    'generate_date_dimension',

    # Partition utilities
    'write_with_partition_overwrite',
    'get_affected_partitions',
    'delete_partition_directories',

    # PostgreSQL utilities
    'load_large_dataset',
    'export_to_csv',
    'load_csv_with_copy',
    'apply_retention_policy',
]
