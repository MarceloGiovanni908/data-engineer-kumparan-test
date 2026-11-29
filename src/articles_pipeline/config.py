"""Settings shared by the DAGs, the scripts and the tests.

Values that are design decisions (lookback, retention, lock key, chunk bounds) live
here so there is exactly one place to read or change them.
"""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

# Name of the row in etl.watermark.
PIPELINE_NAME = "articles"

# Airflow connection ids (defined as AIRFLOW_CONN_* in docker-compose.yaml).
SOURCE_CONN_ID = "source_db"          # etl_reader, read-only
WAREHOUSE_CONN_ID = "warehouse_db"    # etl_writer
SOURCE_APP_CONN_ID = "source_app_db"  # app_writer, airflow-cli only (seed/simulator/tests)

# The source columns, in table order.
SOURCE_COLUMNS = (
    "id",
    "title",
    "content",
    "published_at",
    "author_id",
    "created_at",
    "updated_at",
    "deleted_at",
)

# Incremental extract re-reads this much before the watermark to catch rows whose
# transaction committed late (updated_at is set when the transaction starts).
LOOKBACK = timedelta(minutes=15)

# A manual rerun window longer than this is rejected; use the backfill DAG instead.
MAX_MANUAL_WINDOW = timedelta(days=31)

# Freshness warning threshold.
FRESHNESS_THRESHOLD = timedelta(hours=2)

# Merged staging rows and intermediate CSV files are kept this long.
STAGING_RETENTION = timedelta(days=7)
CSV_RETENTION = timedelta(days=7)

# One PostgreSQL advisory lock serialises every job that writes to dwh.dim_articles
# or etl.watermark (hourly merge, backfill chunk, reconcile).
ADVISORY_LOCK_KEY = 72310001
LOCK_WAIT_HOURLY = timedelta(seconds=60)
LOCK_WAIT_BACKFILL = timedelta(minutes=5)
LOCK_WAIT_RECONCILE = timedelta(minutes=5)

# Backfill chunking by id range.
DEFAULT_CHUNK_SIZE = 50_000
MIN_CHUNK_SIZE = 50_000
MAX_CHUNK_SIZE = 100_000

# Reconcile: hash buckets of 100k ids, mismatching buckets re-hashed in 1k buckets,
# mismatching 1k buckets compared row by row.
RECONCILE_BUCKET_SIZES = (100_000, 1_000)
# Safety stop: more missing rows than this means the warehouse was never backfilled.
RECONCILE_MAX_RELOAD = 100_000


def data_dir() -> Path:
    """Directory for intermediate CSV files (mounted at /opt/airflow/data)."""
    return Path(os.environ.get("ARTICLES_DATA_DIR", "/opt/airflow/data"))
