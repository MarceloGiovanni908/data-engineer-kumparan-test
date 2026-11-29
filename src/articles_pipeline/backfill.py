"""Historical backfill in id-range chunks, resumable.

plan_backfill
    Reads the source clock (now()), min(id), max(id) and count(*) in one statement,
    and records one etl.backfill_run row plus one etl.backfill_progress row per
    chunk. Triggering the same backfill_id again resumes the existing plan.

run_backfill_chunks
    For every pending chunk: extract the id range (soft-deleted rows included) to
    CSV, load it into staging, validate, then in ONE transaction under the advisory
    lock: merge, mark the chunk done, write run_log. A crash between chunks loses at
    most the chunk in progress; the next attempt starts from the first pending chunk.

init_watermark
    When every chunk is done, sets the watermark to the source time at which the
    backfill STARTED. Rows changed while the backfill ran have a later updated_at /
    deleted_at, so the first hourly run picks them up again.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from articles_pipeline.config import LOCK_WAIT_BACKFILL, PIPELINE_NAME
from articles_pipeline.db import acquire_pipeline_lock
from articles_pipeline.errors import BackfillIncompleteError
from articles_pipeline.extract import copy_to_csv, id_range_predicate, iso, safe_name
from articles_pipeline.load import load_csv_to_staging
from articles_pipeline.merge import mark_staging_merged, merge_batch
from articles_pipeline.quality import validate_staging, warehouse_counts
from articles_pipeline.runlog import insert_run_log

log = logging.getLogger(__name__)


def plan_chunks(id_min: int | None, id_max: int | None, chunk_size: int) -> list[tuple[int, int, int]]:
    """Inclusive id ranges ``(chunk_no, id_from, id_to)`` covering [id_min, id_max]."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if id_min is None or id_max is None:
        return []
    chunks = []
    chunk_no, lo = 1, id_min
    while lo <= id_max:
        hi = min(lo + chunk_size - 1, id_max)
        chunks.append((chunk_no, lo, hi))
        chunk_no += 1
        lo = hi + 1
    return chunks


def chunk_run_id(backfill_id: str, chunk_no: int) -> str:
    return f"articles_backfill__{backfill_id}__chunk_{chunk_no:05d}"


def _status(warehouse: psycopg.Connection, backfill_id: str) -> dict | None:
    row = warehouse.execute(
        """
        SELECT r.source_started_at, r.id_min, r.id_max, r.source_rows, r.chunk_size, r.status,
               count(p.*)                                   AS chunks_total,
               count(p.*) FILTER (WHERE p.status = 'done')  AS chunks_done,
               COALESCE(sum(p.rows_loaded), 0)              AS rows_loaded
        FROM etl.backfill_run AS r
        LEFT JOIN etl.backfill_progress AS p USING (backfill_id)
        WHERE r.backfill_id = %s
        GROUP BY r.backfill_id
        """,
        (backfill_id,),
    ).fetchone()
    if row is None:
        return None
    keys = ("source_started_at", "id_min", "id_max", "source_rows", "chunk_size", "status",
            "chunks_total", "chunks_done", "rows_loaded")
    out = dict(zip(keys, row))
    out["source_started_at"] = iso(out["source_started_at"])
    out["rows_loaded"] = int(out["rows_loaded"])
    out["backfill_id"] = backfill_id
    return out


def plan_backfill(
    source: psycopg.Connection,
    warehouse: psycopg.Connection,
    *,
    backfill_id: str,
    chunk_size: int,
) -> dict:
    existing = _status(warehouse, backfill_id)
    if existing:
        log.info("backfill %s already planned, resuming: %s", backfill_id, existing)
        return {**existing, "resumed": True}

    started_at, id_min, id_max, n = source.execute(
        "SELECT now(), min(id), max(id), count(*) FROM public.articles"
    ).fetchone()
    chunks = plan_chunks(id_min, id_max, chunk_size)

    with warehouse.transaction(), warehouse.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl.backfill_run
                (backfill_id, source_started_at, id_min, id_max, source_rows, chunk_size)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (backfill_id, started_at, id_min, id_max, n, chunk_size),
        )
        if chunks:
            cur.executemany(
                "INSERT INTO etl.backfill_progress (backfill_id, chunk_no, id_from, id_to) "
                "VALUES (%s, %s, %s, %s)",
                [(backfill_id, c, lo, hi) for c, lo, hi in chunks],
            )

    plan = _status(warehouse, backfill_id)
    log.info("backfill %s planned: %s", backfill_id, plan)
    return {**plan, "resumed": False}


def run_backfill_chunks(
    source: psycopg.Connection,
    warehouse: psycopg.Connection,
    *,
    backfill_id: str,
    data_dir: Path,
    max_chunks: int | None = None,
) -> dict:
    pending = warehouse.execute(
        """
        SELECT chunk_no, id_from, id_to FROM etl.backfill_progress
        WHERE backfill_id = %s AND status = 'pending'
        ORDER BY chunk_no
        """,
        (backfill_id,),
    ).fetchall()
    total = warehouse.execute(
        "SELECT count(*) FROM etl.backfill_progress WHERE backfill_id = %s", (backfill_id,)
    ).fetchone()[0]

    done_now, rows_now = 0, 0
    for chunk_no, id_from, id_to in pending[:max_chunks]:
        run_id = chunk_run_id(backfill_id, chunk_no)
        started = datetime.now(timezone.utc)
        csv_path = Path(data_dir) / "articles" / "backfill" / f"{safe_name(run_id)}.csv"

        stats = copy_to_csv(source, id_range_predicate(id_from, id_to), csv_path,
                            with_source_totals=False)
        load_csv_to_staging(warehouse, run_id=run_id, csv_path=csv_path)
        validate_staging(warehouse, run_id)

        with warehouse.transaction(), warehouse.cursor() as cur:
            acquire_pipeline_lock(cur, LOCK_WAIT_BACKFILL)
            status = cur.execute(
                "SELECT status FROM etl.backfill_progress "
                "WHERE backfill_id = %s AND chunk_no = %s FOR UPDATE",
                (backfill_id, chunk_no),
            ).fetchone()[0]
            if status == "done":  # finished by an earlier attempt
                continue
            counts = merge_batch(cur, run_id)
            mark_staging_merged(cur, run_id)
            cur.execute(
                "UPDATE etl.backfill_progress SET status = 'done', rows_loaded = %s, "
                "finished_at = now() WHERE backfill_id = %s AND chunk_no = %s",
                (stats["rows_extracted"], backfill_id, chunk_no),
            )
            insert_run_log(
                cur,
                run_id=run_id,
                job="backfill",
                mode="backfill",
                status="success",
                rows_extracted=stats["rows_extracted"],
                rows_inserted=counts["inserted"],
                rows_updated=counts["updated"],
                rows_unchanged=counts["unchanged"],
                rows_soft_deleted=counts["soft_deleted"],
                rows_restored=counts["restored"],
                details={"backfill_id": backfill_id, "chunk_no": chunk_no,
                         "id_from": id_from, "id_to": id_to},
                started_at=started,
            )

        # Staging keeps the rows for 7 days; the CSV is no longer needed.
        csv_path.unlink(missing_ok=True)
        done_now += 1
        rows_now += stats["rows_extracted"]
        log.info(
            "backfill %s chunk %s/%s ids %s-%s: %s rows (inserted %s, updated %s, unchanged %s)",
            backfill_id, chunk_no, total, id_from, id_to, stats["rows_extracted"],
            counts["inserted"], counts["updated"], counts["unchanged"],
        )

    remaining = warehouse.execute(
        "SELECT count(*) FROM etl.backfill_progress WHERE backfill_id = %s AND status = 'pending'",
        (backfill_id,),
    ).fetchone()[0]
    return {"chunks_total": total, "chunks_done_now": done_now, "rows_loaded_now": rows_now,
            "chunks_remaining": remaining}


def init_watermark(warehouse: psycopg.Connection, *, backfill_id: str,
                   pipeline: str = PIPELINE_NAME) -> dict:
    with warehouse.transaction(), warehouse.cursor() as cur:
        acquire_pipeline_lock(cur, LOCK_WAIT_BACKFILL)
        row = cur.execute(
            "SELECT source_started_at, status FROM etl.backfill_run WHERE backfill_id = %s FOR UPDATE",
            (backfill_id,),
        ).fetchone()
        if row is None:
            raise BackfillIncompleteError(f"backfill {backfill_id!r} has not been planned")
        started_at, status = row
        pending = cur.execute(
            "SELECT count(*) FROM etl.backfill_progress WHERE backfill_id = %s AND status <> 'done'",
            (backfill_id,),
        ).fetchone()[0]
        if pending:
            raise BackfillIncompleteError(
                f"backfill {backfill_id!r} still has {pending} pending chunks; rerun the DAG to resume"
            )

        if status == "done":
            # Already initialised by an earlier run of this backfill; hourly runs may
            # have moved the watermark since, so leave it alone.
            wm = cur.execute(
                "SELECT wm_updated, wm_deleted FROM etl.watermark WHERE pipeline = %s", (pipeline,)
            ).fetchone()
            changed = False
        else:
            # LEAST: if a watermark already exists (a second, newer backfill), never
            # move it forward past rows the hourly job has not read yet.
            wm = cur.execute(
                """
                INSERT INTO etl.watermark (pipeline, wm_updated, wm_deleted, updated_by_run_id)
                VALUES (%(p)s, %(t)s, %(t)s, %(run)s)
                ON CONFLICT (pipeline) DO UPDATE SET
                    wm_updated        = LEAST(etl.watermark.wm_updated, EXCLUDED.wm_updated),
                    wm_deleted        = LEAST(etl.watermark.wm_deleted, EXCLUDED.wm_deleted),
                    updated_at        = now(),
                    updated_by_run_id = EXCLUDED.updated_by_run_id
                RETURNING wm_updated, wm_deleted
                """,
                {"p": pipeline, "t": started_at, "run": f"articles_backfill__{backfill_id}"},
            ).fetchone()
            cur.execute(
                "UPDATE etl.backfill_run SET status = 'done', finished_at = now() WHERE backfill_id = %s",
                (backfill_id,),
            )
            changed = True

    result = {
        "backfill_id": backfill_id,
        "source_started_at": iso(started_at),
        "wm_updated": iso(wm[0]) if wm else None,
        "wm_deleted": iso(wm[1]) if wm else None,
        "watermark_initialised_now": changed,
    }
    log.info("backfill %s watermark: %s", backfill_id, result)
    return result


def verify_backfill(source: psycopg.Connection, warehouse: psycopg.Connection, *,
                    backfill_id: str) -> dict:
    """Compare source and warehouse counts after the backfill and record a run_log row."""
    with source.transaction(), source.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        src_total, src_active, src_min_pub, src_max_pub = cur.execute(
            "SELECT count(*), count(*) FILTER (WHERE deleted_at IS NULL), "
            "min(published_at), max(published_at) FROM public.articles"
        ).fetchone()

    with warehouse.transaction(), warehouse.cursor() as cur:
        wh = warehouse_counts(cur)
        status = _status(warehouse, backfill_id)
        messages = []
        if wh["warehouse_total"] != src_total:
            messages.append(
                f"row counts differ: warehouse {wh['warehouse_total']} vs source {src_total} "
                "(rows inserted or deleted in the source after the backfill started are "
                "handled by the hourly run and the daily reconcile)"
            )
        insert_run_log(
            cur,
            run_id=f"articles_backfill__{backfill_id}",
            job="backfill",
            mode="backfill",
            status="success_with_warnings" if messages else "success",
            rows_extracted=status["rows_loaded"] if status else None,
            source_total=src_total,
            source_active=src_active,
            warehouse_total=wh["warehouse_total"],
            warehouse_active=wh["warehouse_active"],
            message="; ".join(messages) or "backfill complete",
            details={"backfill": status,
                     "source_published_at_range": [iso(src_min_pub), iso(src_max_pub)],
                     "duplicate_ids": wh["duplicate_ids"]},
        )

    result = {
        "source_total": src_total,
        "source_active": src_active,
        "warehouse_total": wh["warehouse_total"],
        "warehouse_active": wh["warehouse_active"],
        "duplicate_ids": wh["duplicate_ids"],
        "source_published_at_min": iso(src_min_pub),
        "source_published_at_max": iso(src_max_pub),
        "warnings": messages,
    }
    for m in messages:
        log.warning("backfill %s: %s", backfill_id, m)
    log.info("backfill %s verified: %s", backfill_id, result)
    return result
