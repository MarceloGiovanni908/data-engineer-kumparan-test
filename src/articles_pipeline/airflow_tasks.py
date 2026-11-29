"""Glue between Airflow and the pipeline functions.

Each function here is the body of one Airflow task: it reads the task context,
opens the database connections from the Airflow connections, calls the pipeline
code and returns a small JSON-serialisable dict (stored as XCom).

Error policy:
  * NonRetryableError (bad params, missing watermark, data quality) ->
    AirflowFailException: the task fails immediately, no retries.
  * everything else (connection lost, lock busy, ...) is re-raised and retried by
    Airflow: retries=3 with exponential backoff.
"""

from __future__ import annotations

import functools
import logging
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone

from airflow.sdk import get_current_context
from airflow.sdk.exceptions import AirflowFailException

from articles_pipeline import backfill, cleanup, extract, load, merge, quality, reconcile
from articles_pipeline.config import SOURCE_CONN_ID, WAREHOUSE_CONN_ID, data_dir
from articles_pipeline.db import connect_airflow
from articles_pipeline.errors import NonRetryableError
from articles_pipeline.runlog import insert_run_log

log = logging.getLogger("articles_pipeline")


def fail_fast(fn):
    """Turn NonRetryableError into AirflowFailException (no retries)."""

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except NonRetryableError as exc:
            raise AirflowFailException(f"{type(exc).__name__}: {exc}") from exc

    return wrapper


@contextmanager
def connections(*conn_ids: str):
    with ExitStack() as stack:
        conns = []
        for conn_id in conn_ids:
            conn = connect_airflow(conn_id)
            stack.callback(conn.close)
            conns.append(conn)
        yield conns


def pipeline_run_id(context) -> str:
    """Deterministic id for the run: '<dag_id>__<airflow run_id>'.

    Clearing and re-running the same Airflow run gives the same id, so the staging
    upsert on (run_id, id) is idempotent.
    """
    ti = context["ti"]
    return f"{ti.dag_id}__{ti.run_id}"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# --------------------------------------------------------------------- hourly
@fail_fast
def hourly_extract() -> dict:
    ctx = get_current_context()
    run_id = pipeline_run_id(ctx)
    started_at = utcnow()
    with connections(SOURCE_CONN_ID, WAREHOUSE_CONN_ID) as (source, warehouse):
        info = extract.run_extract(
            source, warehouse, run_id=run_id, params=dict(ctx["params"]),
            data_dir=data_dir(), now=started_at,
        )
    info["started_at"] = started_at.isoformat()
    return info


@fail_fast
def hourly_load(extract_info: dict) -> dict:
    with connections(WAREHOUSE_CONN_ID) as (warehouse,):
        staged = load.load_csv_to_staging(
            warehouse, run_id=extract_info["run_id"], csv_path=extract_info["csv_path"]
        )
    return {**extract_info, "load": staged}


@fail_fast
def hourly_validate(info: dict) -> dict:
    with connections(WAREHOUSE_CONN_ID) as (warehouse,):
        checks = quality.validate_staging(warehouse, info["run_id"])
    return {**info, "validation": checks}


@fail_fast
def hourly_merge(info: dict) -> dict:
    with connections(WAREHOUSE_CONN_ID) as (warehouse,):
        merged = merge.run_hourly_merge(
            warehouse, run_id=info["run_id"], extract_info=info,
            started_at=datetime.fromisoformat(info["started_at"]),
        )
    return {**info, "merge": merged}


@fail_fast
def hourly_quality(info: dict) -> dict:
    with connections(WAREHOUSE_CONN_ID) as (warehouse,):
        summary = quality.post_merge_checks(
            warehouse, run_id=info["run_id"], log_id=info["merge"]["log_id"],
            extract_info=info, now=utcnow(),
        )
    m = info["merge"]
    # One line that sums the run up (handy for screenshots of the task log).
    log.info(
        "RUN SUMMARY %s | mode=%s extracted=%s inserted=%s updated=%s unchanged=%s "
        "soft_deleted=%s restored=%s | source total=%s active=%s | warehouse total=%s "
        "active=%s | watermark updated_at=%s deleted_at=%s | status=%s",
        info["run_id"], info["mode"], info["rows_extracted"], m["inserted"], m["updated"],
        m["unchanged"], m["soft_deleted"], m["restored"], summary["source_total"],
        summary["source_active"], summary["warehouse_total"], summary["warehouse_active"],
        m["wm_updated_after"], m["wm_deleted_after"], summary["status"],
    )
    return summary


# ------------------------------------------------------------------- backfill
@fail_fast
def backfill_plan() -> dict:
    params = get_current_context()["params"]
    with connections(SOURCE_CONN_ID, WAREHOUSE_CONN_ID) as (source, warehouse):
        return backfill.plan_backfill(
            source, warehouse, backfill_id=params["backfill_id"],
            chunk_size=int(params["chunk_size"]),
        )


@fail_fast
def backfill_load_chunks(plan: dict) -> dict:
    with connections(SOURCE_CONN_ID, WAREHOUSE_CONN_ID) as (source, warehouse):
        result = backfill.run_backfill_chunks(
            source, warehouse, backfill_id=plan["backfill_id"], data_dir=data_dir()
        )
    if result["chunks_remaining"]:
        raise RuntimeError(f"{result['chunks_remaining']} chunks still pending")  # retried
    return {**plan, "chunks": result}


@fail_fast
def backfill_init_watermark(info: dict) -> dict:
    with connections(WAREHOUSE_CONN_ID) as (warehouse,):
        return {**info, "watermark": backfill.init_watermark(warehouse, backfill_id=info["backfill_id"])}


@fail_fast
def backfill_verify(info: dict) -> dict:
    with connections(SOURCE_CONN_ID, WAREHOUSE_CONN_ID) as (source, warehouse):
        return backfill.verify_backfill(source, warehouse, backfill_id=info["backfill_id"])


# ------------------------------------------------------------------ reconcile
@fail_fast
def reconcile_run() -> dict:
    ctx = get_current_context()
    with connections(SOURCE_CONN_ID, WAREHOUSE_CONN_ID) as (source, warehouse):
        return reconcile.run_reconcile(source, warehouse, run_id=pipeline_run_id(ctx), now=utcnow())


@fail_fast
def cleanup_run() -> dict:
    with connections(WAREHOUSE_CONN_ID) as (warehouse,):
        staging_rows = cleanup.cleanup_staging(warehouse)
    csv_files = cleanup.cleanup_csv(data_dir(), now=utcnow())
    return {"staging_rows_deleted": staging_rows, "csv_files_deleted": csv_files}


# ------------------------------------------------------------------ callbacks
def record_task_failure(context) -> None:
    """on_failure_callback: add a 'failed' row to etl.run_log. Never raises."""
    try:
        ti = context["ti"]
        job = {"articles_hourly": "hourly", "articles_backfill": "backfill",
               "articles_reconcile_daily": "reconcile"}.get(ti.dag_id, ti.dag_id)
        exc = context.get("exception")
        with connections(WAREHOUSE_CONN_ID) as (warehouse,):
            with warehouse.transaction(), warehouse.cursor() as cur:
                insert_run_log(
                    cur,
                    run_id=pipeline_run_id(context),
                    job=job,
                    status="failed",
                    message=f"task {ti.task_id} failed: {type(exc).__name__ if exc else ''}: {exc}"[:2000],
                    details={"task_id": ti.task_id, "try_number": ti.try_number},
                )
    except Exception:  # noqa: BLE001 - a callback must not hide the real failure
        log.exception("could not record the failure in etl.run_log")
