"""Data-quality checks.

Critical checks fail the run (DataQualityError, not retried):
  before the merge, on the staged batch:
    * id is not NULL
    * required columns are not NULL
    * updated_at >= created_at
  after the merge, on the warehouse:
    * every staged id is in dwh.dim_articles with updated_at >= the staged value
    * no duplicate ids
    * updated_at >= created_at

Warnings are logged and stored in etl.run_log.details, but do not fail the run,
because they have normal explanations:
    * source and warehouse row counts differ (hard deletes waiting for the daily
      reconcile, or rows that committed later than the lookback)
    * freshness: warehouse more than 2 h behind the source, or no successful hourly
      run in the last 2 h

The post-merge checks run after the merge has committed, so a failure there marks
the run failed (red in Airflow, status 'failed' in etl.run_log) for a person to
investigate; the pre-merge checks are the ones that keep bad rows out.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

import psycopg
from psycopg.rows import dict_row

from articles_pipeline.config import FRESHNESS_THRESHOLD
from articles_pipeline.errors import DataQualityError
from articles_pipeline.runlog import update_run_log

log = logging.getLogger(__name__)


def validate_staging(warehouse: psycopg.Connection, run_id: str) -> dict:
    with warehouse.cursor(row_factory=dict_row) as cur:
        checks = cur.execute(
            """
            SELECT count(*)                                            AS rows_staged,
                   count(*) FILTER (WHERE id IS NULL)                  AS null_id,
                   count(*) FILTER (WHERE title IS NULL OR content IS NULL
                                       OR author_id IS NULL OR created_at IS NULL
                                       OR updated_at IS NULL)          AS null_required,
                   count(*) FILTER (WHERE updated_at < created_at)     AS updated_before_created
            FROM staging.articles
            WHERE run_id = %s
            """,
            (run_id,),
        ).fetchone()
    failed = {k: v for k, v in checks.items() if k != "rows_staged" and v}
    if failed:
        raise DataQualityError(
            f"staged batch {run_id} failed critical checks {failed}; nothing was merged. "
            f"Inspect: SELECT * FROM staging.articles WHERE run_id = '{run_id}'"
        )
    log.info("validate %s: passed %s", run_id, checks)
    return checks


def warehouse_counts(cur: psycopg.Cursor) -> dict:
    """One scan of dwh.dim_articles: counts plus the two critical table-wide checks."""
    cur.execute(
        """
        SELECT count(*)                                                AS rows_total,
               count(*) - count(DISTINCT id)                           AS duplicate_ids,
               count(*) FILTER (WHERE updated_at < created_at)         AS updated_before_created,
               count(*) FILTER (WHERE hard_deleted_detected_at IS NULL) AS warehouse_total,
               count(*) FILTER (WHERE NOT is_deleted)                  AS warehouse_active,
               count(*) FILTER (WHERE deleted_at IS NOT NULL
                                  AND hard_deleted_detected_at IS NULL) AS soft_deleted,
               count(*) FILTER (WHERE hard_deleted_detected_at IS NOT NULL) AS hard_deleted,
               max(updated_at)                                         AS max_updated_at
        FROM dwh.dim_articles
        """
    )
    names = [d.name for d in cur.description]
    return dict(zip(names, cur.fetchone()))


def freshness(cur: psycopg.Cursor, *, source_max_updated_at, warehouse_max_updated_at,
              now: datetime) -> tuple[dict, list[str]]:
    last_ok = cur.execute(
        """
        SELECT max(finished_at) FROM etl.run_log
        WHERE job = 'hourly' AND mode = 'scheduled'
          AND status IN ('success', 'success_with_warnings')
        """
    ).fetchone()[0]

    if isinstance(source_max_updated_at, str):
        source_max_updated_at = datetime.fromisoformat(source_max_updated_at)

    lag = None
    if source_max_updated_at and warehouse_max_updated_at:
        lag = max(source_max_updated_at - warehouse_max_updated_at, timedelta(0))

    warnings = []
    if lag is not None and lag > FRESHNESS_THRESHOLD:
        warnings.append(f"warehouse is {lag} behind the source (threshold {FRESHNESS_THRESHOLD})")
    if last_ok is not None and now - last_ok > FRESHNESS_THRESHOLD:
        warnings.append(f"last successful scheduled hourly run finished at {last_ok.isoformat()}")

    info = {
        "source_max_updated_at": source_max_updated_at.isoformat() if source_max_updated_at else None,
        "warehouse_max_updated_at": warehouse_max_updated_at.isoformat() if warehouse_max_updated_at else None,
        "lag_seconds": lag.total_seconds() if lag is not None else None,
        "last_successful_hourly_run": last_ok.isoformat() if last_ok else None,
    }
    return info, warnings


def count_warnings(source_total, source_active, wh: dict) -> list[str]:
    warnings = []
    if source_total is None:
        return warnings
    diff_total = wh["warehouse_total"] - source_total
    if diff_total > 0:
        warnings.append(
            f"warehouse has {diff_total} more rows than the source ({wh['warehouse_total']} vs "
            f"{source_total}): ids hard-deleted in the source, flagged by the daily reconcile"
        )
    elif diff_total < 0:
        warnings.append(
            f"warehouse has {-diff_total} fewer rows than the source ({wh['warehouse_total']} vs "
            f"{source_total}): rows not loaded yet (backfill unfinished or a commit later than "
            "the lookback); the daily reconcile reloads them"
        )
    if source_active is not None and wh["warehouse_active"] != source_active:
        warnings.append(
            f"active rows differ: warehouse {wh['warehouse_active']} vs source {source_active}"
        )
    return warnings


def post_merge_checks(
    warehouse: psycopg.Connection,
    *,
    run_id: str,
    log_id: int,
    extract_info: dict,
    now: datetime,
) -> dict:
    with warehouse.transaction(), warehouse.cursor() as cur:
        missing_or_stale = cur.execute(
            """
            SELECT count(*)
            FROM staging.articles AS s
            LEFT JOIN dwh.dim_articles AS d ON d.id = s.id
            WHERE s.run_id = %s AND (d.id IS NULL OR d.updated_at < s.updated_at)
            """,
            (run_id,),
        ).fetchone()[0]
        wh = warehouse_counts(cur)
        fresh, fresh_warnings = freshness(
            cur,
            source_max_updated_at=extract_info.get("source_max_updated_at"),
            warehouse_max_updated_at=wh["max_updated_at"],
            now=now,
        )

        critical = {}
        if missing_or_stale:
            critical["batch_rows_missing_or_older_in_warehouse"] = missing_or_stale
        if wh["duplicate_ids"]:
            critical["duplicate_ids"] = wh["duplicate_ids"]
        if wh["updated_before_created"]:
            critical["updated_before_created"] = wh["updated_before_created"]

        warnings = count_warnings(extract_info.get("source_total"),
                                  extract_info.get("source_active"), wh) + fresh_warnings

        status = "failed" if critical else ("success_with_warnings" if warnings else "success")
        message = "; ".join(
            ([f"critical: {critical}"] if critical else []) + warnings
        ) or None
        update_run_log(
            cur,
            log_id,
            status=status,
            warehouse_total=wh["warehouse_total"],
            warehouse_active=wh["warehouse_active"],
            message=message,
            merge_details={
                "quality": {
                    "critical": critical,
                    "warnings": warnings,
                    "duplicate_ids": wh["duplicate_ids"],
                    "updated_before_created": wh["updated_before_created"],
                    "batch_rows_missing_or_older": missing_or_stale,
                },
                "freshness": fresh,
            },
        )

    summary = {
        "status": status,
        "source_total": extract_info.get("source_total"),
        "source_active": extract_info.get("source_active"),
        "warehouse_total": wh["warehouse_total"],
        "warehouse_active": wh["warehouse_active"],
        "warehouse_soft_deleted": wh["soft_deleted"],
        "warehouse_hard_deleted": wh["hard_deleted"],
        "warnings": warnings,
        "freshness": fresh,
    }
    for w in warnings:
        log.warning("data quality warning (%s): %s", run_id, w)
    if critical:
        raise DataQualityError(f"post-merge checks failed for {run_id}: {critical}")
    log.info("quality %s: %s", run_id, summary)
    return summary
