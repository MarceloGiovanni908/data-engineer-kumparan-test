"""Retention: merged staging rows and intermediate CSV files older than 7 days.

Staging rows that were never merged (a failed run) are kept until someone looks at
them; only merged rows are deleted.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from pathlib import Path

import psycopg

from articles_pipeline.config import CSV_RETENTION, STAGING_RETENTION

log = logging.getLogger(__name__)


def cleanup_staging(warehouse: psycopg.Connection, retention: timedelta = STAGING_RETENTION) -> int:
    with warehouse.transaction(), warehouse.cursor() as cur:
        cur.execute("DELETE FROM staging.articles WHERE merged_at < now() - %s", (retention,))
        deleted = cur.rowcount
    log.info("cleanup: deleted %s merged staging rows older than %s", deleted, retention)
    return deleted


def cleanup_csv(data_dir: Path, *, now: datetime, retention: timedelta = CSV_RETENTION) -> int:
    root = Path(data_dir) / "articles"
    if not root.exists():
        return 0
    cutoff = (now - retention).timestamp()
    removed = 0
    for path in root.rglob("*"):
        if path.is_file() and path.suffix in {".csv", ".part"} and path.stat().st_mtime < cutoff:
            path.unlink(missing_ok=True)
            removed += 1
    log.info("cleanup: removed %s CSV files older than %s", removed, retention)
    return removed
