"""Merge: staging.articles (one run) -> dwh.dim_articles, plus the watermark.

The upsert only changes a warehouse row when the staged version is at least as new
(updated_at >=) AND a business column actually differs. Audit columns are not
compared, so merging the same batch twice reports 0 inserted / 0 updated the second
time, and an older copy of a row can never overwrite a newer one.

For the hourly job, the upsert, the watermark update, marking staging as merged and
the run_log row are one transaction, under the pipeline advisory lock. If anything
fails, nothing is committed and the watermark stays where it was.
"""

from __future__ import annotations

import logging
from datetime import datetime

import psycopg
from psycopg import sql

from articles_pipeline.config import LOCK_WAIT_HOURLY, PIPELINE_NAME
from articles_pipeline.db import acquire_pipeline_lock
from articles_pipeline.errors import WatermarkMissingError
from articles_pipeline.runlog import insert_run_log
from articles_pipeline.windows import SCHEDULED

log = logging.getLogger(__name__)

# {id_filter} is empty, or "AND id = ANY(%(ids)s::bigint[])" for the reconcile reload.
_MERGE_SQL = """
WITH src AS (
    SELECT id, title, content, published_at, author_id, created_at, updated_at, deleted_at
    FROM staging.articles
    WHERE run_id = %(run_id)s {id_filter}
),
before AS (
    -- State of the warehouse before this statement (same snapshot as the upsert).
    SELECT s.id,
           d.id IS NOT NULL               AS existed,
           COALESCE(d.is_deleted, FALSE)  AS was_deleted
    FROM src AS s
    LEFT JOIN dwh.dim_articles AS d ON d.id = s.id
),
upserted AS (
    INSERT INTO dwh.dim_articles AS t
        (id, title, content, published_at, author_id, created_at, updated_at, deleted_at,
         _etl_run_id)
    SELECT id, title, content, published_at, author_id, created_at, updated_at, deleted_at,
           %(run_id)s
    FROM src
    ORDER BY id
    ON CONFLICT (id) DO UPDATE SET
        title                    = EXCLUDED.title,
        content                  = EXCLUDED.content,
        published_at             = EXCLUDED.published_at,
        author_id                = EXCLUDED.author_id,
        created_at               = EXCLUDED.created_at,
        updated_at               = EXCLUDED.updated_at,
        deleted_at               = EXCLUDED.deleted_at,
        hard_deleted_detected_at = NULL,     -- the id exists in the source again
        _last_loaded_at          = now(),
        _etl_run_id              = EXCLUDED._etl_run_id
    WHERE EXCLUDED.updated_at >= t.updated_at
      AND (
            (t.title, t.content, t.published_at, t.author_id,
             t.created_at, t.updated_at, t.deleted_at)
            IS DISTINCT FROM
            (EXCLUDED.title, EXCLUDED.content, EXCLUDED.published_at, EXCLUDED.author_id,
             EXCLUDED.created_at, EXCLUDED.updated_at, EXCLUDED.deleted_at)
         OR t.hard_deleted_detected_at IS NOT NULL
      )
    RETURNING t.id, t.is_deleted
)
SELECT
    count(*)                                                      AS rows_in_batch,
    count(u.id) FILTER (WHERE NOT b.existed)                      AS inserted,
    count(u.id) FILTER (WHERE b.existed)                          AS updated,
    count(*)    FILTER (WHERE u.id IS NULL)                       AS unchanged,
    count(u.id) FILTER (WHERE u.is_deleted AND NOT b.was_deleted) AS soft_deleted,
    count(u.id) FILTER (WHERE b.was_deleted AND NOT u.is_deleted) AS restored
FROM before AS b
LEFT JOIN upserted AS u ON u.id = b.id
"""

_WATERMARK_SQL = """
UPDATE etl.watermark AS w
SET wm_updated        = GREATEST(w.wm_updated, b.max_updated),   -- GREATEST ignores NULL:
    wm_deleted        = GREATEST(w.wm_deleted, b.max_deleted),   -- an empty batch keeps it
    updated_at        = now(),
    updated_by_run_id = %(run_id)s
FROM (
    SELECT max(updated_at) AS max_updated, max(deleted_at) AS max_deleted
    FROM staging.articles
    WHERE run_id = %(run_id)s
) AS b
WHERE w.pipeline = %(pipeline)s
RETURNING w.wm_updated, w.wm_deleted
"""


def merge_batch(cur: psycopg.Cursor, run_id: str, ids: list[int] | None = None) -> dict:
    """Upsert the staged rows of ``run_id`` (optionally only ``ids``). No commit."""
    id_filter = "AND id = ANY(%(ids)s::bigint[])" if ids is not None else ""
    query = sql.SQL(_MERGE_SQL.format(id_filter=id_filter))
    row = cur.execute(query, {"run_id": run_id, "ids": ids}).fetchone()
    keys = ("rows_in_batch", "inserted", "updated", "unchanged", "soft_deleted", "restored")
    return dict(zip(keys, row))


def advance_watermark(cur: psycopg.Cursor, run_id: str, pipeline: str = PIPELINE_NAME) -> tuple:
    row = cur.execute(_WATERMARK_SQL, {"run_id": run_id, "pipeline": pipeline}).fetchone()
    if row is None:
        raise WatermarkMissingError(f"etl.watermark has no row for pipeline {pipeline!r}")
    return row


def mark_staging_merged(cur: psycopg.Cursor, run_id: str) -> None:
    cur.execute(
        "UPDATE staging.articles SET merged_at = now() WHERE run_id = %s AND merged_at IS NULL",
        (run_id,),
    )


def run_hourly_merge(
    warehouse: psycopg.Connection,
    *,
    run_id: str,
    extract_info: dict,
    started_at: datetime,
) -> dict:
    mode = extract_info["mode"]
    wm_before = extract_info.get("watermark_before") or {}

    with warehouse.transaction(), warehouse.cursor() as cur:
        acquire_pipeline_lock(cur, LOCK_WAIT_HOURLY)
        counts = merge_batch(cur, run_id)

        wm_after = (None, None)
        if mode == SCHEDULED:
            wm_after = advance_watermark(cur, run_id)

        mark_staging_merged(cur, run_id)
        log_id = insert_run_log(
            cur,
            run_id=run_id,
            job="hourly",
            mode=mode,
            status="merged",
            window_start=extract_info.get("window_start"),
            window_end=extract_info.get("window_end"),
            wm_updated_before=wm_before.get("wm_updated"),
            wm_deleted_before=wm_before.get("wm_deleted"),
            wm_updated_after=wm_after[0],
            wm_deleted_after=wm_after[1],
            rows_extracted=extract_info.get("rows_extracted"),
            rows_inserted=counts["inserted"],
            rows_updated=counts["updated"],
            rows_unchanged=counts["unchanged"],
            rows_soft_deleted=counts["soft_deleted"],
            rows_restored=counts["restored"],
            source_total=extract_info.get("source_total"),
            source_active=extract_info.get("source_active"),
            details={"window": extract_info.get("window"), "csv_path": extract_info.get("csv_path")},
            started_at=started_at,
        )

    result = {
        "log_id": log_id,
        "mode": mode,
        **counts,
        "wm_updated_after": wm_after[0].isoformat() if wm_after[0] else None,
        "wm_deleted_after": wm_after[1].isoformat() if wm_after[1] else None,
    }
    log.info("merge %s: %s", run_id, result)
    return result
