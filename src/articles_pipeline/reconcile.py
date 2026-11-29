"""Daily reconcile: hard deletes, missing rows and delete-status drift.

The incremental extract cannot see a row that was physically DELETEd from the
source. This job compares the set of ids (and their delete status) in the source
with the warehouse:

1. Hash buckets. For each bucket of 100,000 ids, both sides compute
       count(*), md5(string_agg(id || ':' || is_soft_deleted, ',' ORDER BY id))
   Warehouse rows already flagged as hard-deleted are excluded, so they do not
   mismatch forever.
2. Drill down. A bucket whose (count, hash) differs is re-hashed in buckets of
   1,000 ids; a 1,000-id bucket that still differs is compared row by row.
3. Classify every differing id (pure function, unit-tested):
     * in warehouse, not in source            -> hard_deleted: set hard_deleted_detected_at
     * in source, not in warehouse            -> missing: reload with the guarded upsert
                                                 (logged as a warning)
     * both, delete status differs            -> status_mismatch: copy the source row
                                                 without the updated_at guard
     * the difference is something the next hourly run will pick up anyway
       (updated_at / deleted_at inside its window) -> in_flight: left alone
4. Apply all fixes and write etl.run_log in one warehouse transaction, holding the
   pipeline advisory lock so no merge runs in between. The source side is read in
   one REPEATABLE READ snapshot.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime

import psycopg
from psycopg import sql

from articles_pipeline.config import (
    LOCK_WAIT_RECONCILE,
    LOOKBACK,
    PIPELINE_NAME,
    RECONCILE_BUCKET_SIZES,
    RECONCILE_MAX_RELOAD,
    SOURCE_COLUMNS,
)
from articles_pipeline.db import acquire_pipeline_lock
from articles_pipeline.errors import ReconcileLimitError, WatermarkMissingError
from articles_pipeline.merge import mark_staging_merged, merge_batch
from articles_pipeline.quality import freshness, warehouse_counts
from articles_pipeline.runlog import insert_run_log

log = logging.getLogger(__name__)

SOURCE_TABLE = sql.SQL("public.articles")
SOURCE_FILTER = sql.SQL("TRUE")
WAREHOUSE_TABLE = sql.SQL("dwh.dim_articles")
WAREHOUSE_FILTER = sql.SQL("hard_deleted_detected_at IS NULL")

_HASH = sql.SQL(
    "md5(string_agg(id::text || ':' || CASE WHEN deleted_at IS NULL THEN '0' ELSE '1' END, "
    "',' ORDER BY id))"
)

SAMPLE_IDS = 50  # how many ids of each kind are written to run_log.details


@dataclass
class Differences:
    hard_deleted: list[int] = field(default_factory=list)
    missing: list[int] = field(default_factory=list)
    status_mismatch: list[int] = field(default_factory=list)
    in_flight: list[int] = field(default_factory=list)

    def extend(self, other: "Differences") -> None:
        self.hard_deleted += other.hard_deleted
        self.missing += other.missing
        self.status_mismatch += other.status_mismatch
        self.in_flight += other.in_flight


def classify_differences(
    source_rows: dict[int, tuple[datetime, datetime | None]],
    warehouse_rows: dict[int, tuple[datetime, datetime | None]],
    *,
    updated_after: datetime,
    deleted_after: datetime,
) -> Differences:
    """Classify differing ids. Rows are ``{id: (updated_at, deleted_at)}``.

    ``updated_after`` / ``deleted_after`` are the lower bounds the next scheduled
    hourly run will read (watermark - lookback); a difference inside that window is
    in flight, not drift.
    """
    def hourly_will_read(upd: datetime, dele: datetime | None) -> bool:
        return upd > updated_after or (dele is not None and dele > deleted_after)

    diff = Differences()
    for i in sorted(warehouse_rows.keys() - source_rows.keys()):
        diff.hard_deleted.append(i)
    for i in sorted(source_rows.keys() - warehouse_rows.keys()):
        (diff.in_flight if hourly_will_read(*source_rows[i]) else diff.missing).append(i)
    for i in sorted(source_rows.keys() & warehouse_rows.keys()):
        s_upd, s_del = source_rows[i]
        _, w_del = warehouse_rows[i]
        if (s_del is None) == (w_del is None):
            continue
        (diff.in_flight if hourly_will_read(s_upd, s_del) else diff.status_mismatch).append(i)
    return diff


def bucket_hashes(cur: psycopg.Cursor, table: sql.Composable, where: sql.Composable,
                  lo: int, hi: int, size: int) -> dict[int, tuple[int, str]]:
    query = sql.SQL(
        "SELECT (id - {lo}) / {size} AS bucket, count(*), {hash} FROM {table} "
        "WHERE id BETWEEN {lo} AND {hi} AND {where} GROUP BY 1"
    ).format(lo=sql.Literal(lo), hi=sql.Literal(hi), size=sql.Literal(size),
             hash=_HASH, table=table, where=where)
    return {b: (n, h) for b, n, h in cur.execute(query).fetchall()}


def leaf_rows(cur: psycopg.Cursor, table: sql.Composable, where: sql.Composable,
              lo: int, hi: int) -> dict[int, tuple]:
    query = sql.SQL(
        "SELECT id, updated_at, deleted_at FROM {table} WHERE id BETWEEN {lo} AND {hi} AND {where}"
    ).format(table=table, where=where, lo=sql.Literal(lo), hi=sql.Literal(hi))
    return {i: (u, d) for i, u, d in cur.execute(query).fetchall()}


def compare(src: psycopg.Cursor, wh: psycopg.Cursor, lo: int, hi: int,
            sizes: tuple[int, ...], stats: dict, *, updated_after, deleted_after) -> Differences:
    size = sizes[0]
    s = bucket_hashes(src, SOURCE_TABLE, SOURCE_FILTER, lo, hi, size)
    w = bucket_hashes(wh, WAREHOUSE_TABLE, WAREHOUSE_FILTER, lo, hi, size)
    stats["buckets_compared"] += len(s.keys() | w.keys())
    diff = Differences()
    for b in sorted(s.keys() | w.keys()):
        if s.get(b) == w.get(b):
            continue
        blo = lo + b * size
        bhi = min(blo + size - 1, hi)
        stats["buckets_mismatched"] += 1
        if len(sizes) > 1:
            diff.extend(compare(src, wh, blo, bhi, sizes[1:], stats,
                                updated_after=updated_after, deleted_after=deleted_after))
        else:
            stats["leaf_ranges"].append([blo, bhi])
            diff.extend(classify_differences(
                leaf_rows(src, SOURCE_TABLE, SOURCE_FILTER, blo, bhi),
                leaf_rows(wh, WAREHOUSE_TABLE, WAREHOUSE_FILTER, blo, bhi),
                updated_after=updated_after, deleted_after=deleted_after,
            ))
    return diff


def _stage_source_rows(src: psycopg.Cursor, wh: psycopg.Cursor, run_id: str, ids: list[int]) -> int:
    """Copy the current source rows for ``ids`` into staging under ``run_id``."""
    cols = sql.SQL(", ").join(sql.Identifier(c) for c in SOURCE_COLUMNS)
    rows = src.execute(
        sql.SQL("SELECT {cols} FROM public.articles WHERE id = ANY(%s::bigint[]) ORDER BY id")
        .format(cols=cols),
        (ids,),
    ).fetchall()
    wh.execute("DELETE FROM staging.articles WHERE run_id = %s", (run_id,))
    with wh.copy(sql.SQL("COPY staging.articles (run_id, {cols}) FROM STDIN").format(cols=cols)) as cp:
        for r in rows:
            cp.write_row((run_id, *r))
    return len(rows)


_FORCE_STATUS_SQL = """
UPDATE dwh.dim_articles AS t
SET title = s.title, content = s.content, published_at = s.published_at,
    author_id = s.author_id, created_at = s.created_at, updated_at = s.updated_at,
    deleted_at = s.deleted_at, hard_deleted_detected_at = NULL,
    _last_loaded_at = now(), _etl_run_id = %(run_id)s
FROM staging.articles AS s
WHERE s.run_id = %(run_id)s
  AND s.id = t.id
  AND s.id = ANY(%(ids)s::bigint[])
  AND (t.deleted_at IS NULL) <> (s.deleted_at IS NULL)
RETURNING t.id, t.deleted_at IS NULL AS now_active
"""


def run_reconcile(
    source: psycopg.Connection,
    warehouse: psycopg.Connection,
    *,
    run_id: str,
    now: datetime,
    bucket_sizes: tuple[int, ...] = RECONCILE_BUCKET_SIZES,
    max_reload: int = RECONCILE_MAX_RELOAD,
) -> dict:
    stats = {"buckets_compared": 0, "buckets_mismatched": 0, "leaf_ranges": []}

    with warehouse.transaction(), warehouse.cursor() as wh, \
            source.transaction(), source.cursor() as src:
        src.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        acquire_pipeline_lock(wh, LOCK_WAIT_RECONCILE)

        wm = wh.execute(
            "SELECT wm_updated, wm_deleted FROM etl.watermark WHERE pipeline = %s", (PIPELINE_NAME,)
        ).fetchone()
        if wm is None:
            raise WatermarkMissingError("run the articles_backfill DAG before reconciling")
        updated_after, deleted_after = wm[0] - LOOKBACK, wm[1] - LOOKBACK

        s_total, s_active, s_min, s_max, s_max_upd = src.execute(
            "SELECT count(*), count(*) FILTER (WHERE deleted_at IS NULL), min(id), max(id), "
            "max(updated_at) FROM public.articles"
        ).fetchone()
        w_min, w_max = wh.execute(
            "SELECT min(id), max(id) FROM dwh.dim_articles WHERE hard_deleted_detected_at IS NULL"
        ).fetchone()
        bounds = [v for v in (s_min, s_max, w_min, w_max) if v is not None]

        diff = Differences()
        if bounds:
            diff = compare(src, wh, min(bounds), max(bounds), tuple(bucket_sizes), stats,
                           updated_after=updated_after, deleted_after=deleted_after)

        to_fetch = diff.missing + diff.status_mismatch
        if len(to_fetch) > max_reload:
            raise ReconcileLimitError(
                f"{len(diff.missing)} rows missing and {len(diff.status_mismatch)} status "
                f"mismatches exceed the limit of {max_reload}; run articles_backfill instead"
            )

        reloaded = {"inserted": 0, "updated": 0}
        restored, newly_soft_deleted = 0, 0
        if to_fetch:
            _stage_source_rows(src, wh, run_id, to_fetch)
            if diff.missing:
                reloaded = merge_batch(wh, run_id, ids=diff.missing)
            if diff.status_mismatch:
                fixed = wh.execute(_FORCE_STATUS_SQL,
                                   {"run_id": run_id, "ids": diff.status_mismatch}).fetchall()
                restored = sum(1 for _, active in fixed if active)
                newly_soft_deleted = sum(1 for _, active in fixed if not active)
            mark_staging_merged(wh, run_id)

        hard_deleted = 0
        if diff.hard_deleted:
            wh.execute(
                """
                UPDATE dwh.dim_articles
                SET hard_deleted_detected_at = now(), _last_loaded_at = now(), _etl_run_id = %s
                WHERE id = ANY(%s::bigint[]) AND hard_deleted_detected_at IS NULL
                """,
                (run_id, diff.hard_deleted),
            )
            hard_deleted = wh.rowcount

        counts = warehouse_counts(wh)
        fresh, warnings = freshness(wh, source_max_updated_at=s_max_upd,
                                    warehouse_max_updated_at=counts["max_updated_at"], now=now)
        rows_reloaded = reloaded["inserted"] + reloaded["updated"]
        if rows_reloaded:
            warnings.insert(0, f"{rows_reloaded} rows were missing from the warehouse and were "
                               f"reloaded, e.g. ids {diff.missing[:10]}")
        if restored or newly_soft_deleted:
            warnings.insert(0, f"delete status corrected for {restored + newly_soft_deleted} rows "
                               f"({restored} restored, {newly_soft_deleted} soft-deleted), "
                               f"e.g. ids {diff.status_mismatch[:10]}")
        if counts["warehouse_total"] != s_total:
            warnings.append(f"after reconcile: warehouse {counts['warehouse_total']} rows vs "
                            f"source {s_total} (difference is rows in flight for the next hourly run)")

        details = {
            **stats,
            "leaf_ranges": stats["leaf_ranges"][:SAMPLE_IDS],
            "hard_deleted_ids": diff.hard_deleted[:SAMPLE_IDS],
            "missing_ids": diff.missing[:SAMPLE_IDS],
            "status_mismatch_ids": diff.status_mismatch[:SAMPLE_IDS],
            "in_flight_ids": diff.in_flight[:SAMPLE_IDS],
            "in_flight_count": len(diff.in_flight),
            "freshness": fresh,
            "warnings": warnings,
        }
        insert_run_log(
            wh,
            run_id=run_id,
            job="reconcile",
            mode="reconcile",
            status="success_with_warnings" if warnings else "success",
            rows_hard_deleted=hard_deleted,
            rows_reloaded=rows_reloaded,
            rows_restored=restored,
            rows_soft_deleted=newly_soft_deleted,
            source_total=s_total,
            source_active=s_active,
            warehouse_total=counts["warehouse_total"],
            warehouse_active=counts["warehouse_active"],
            message="; ".join(warnings) or None,
            details=details,
            started_at=now,
        )

    result = {
        "hard_deleted_flagged": hard_deleted,
        "missing_reloaded": rows_reloaded,
        "status_corrected": restored + newly_soft_deleted,
        "restored": restored,
        "soft_deleted": newly_soft_deleted,
        "in_flight_skipped": len(diff.in_flight),
        "buckets_compared": stats["buckets_compared"],
        "buckets_mismatched": stats["buckets_mismatched"],
        "hard_deleted_ids": diff.hard_deleted[:SAMPLE_IDS],
        "source_total": s_total,
        "warehouse_total": counts["warehouse_total"],
        "warnings": warnings,
    }
    for w in warnings:
        log.warning("reconcile %s: %s", run_id, w)
    log.info("reconcile %s: %s", run_id, result)
    return result
