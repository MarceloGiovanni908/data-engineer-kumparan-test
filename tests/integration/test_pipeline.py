"""End-to-end behaviour of the pipeline functions on the test databases.

The same functions the DAG tasks call are called here directly, in the same order,
so these tests cover the real SQL without needing the Airflow scheduler.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest

from articles_pipeline import backfill, cleanup, extract, load, merge, quality, reconcile
from articles_pipeline.config import ADVISORY_LOCK_KEY
from articles_pipeline.db import acquire_pipeline_lock
from articles_pipeline.errors import (
    BackfillIncompleteError,
    DataQualityError,
    InvalidWindowError,
    LockBusyError,
    WatermarkMissingError,
)

pytestmark = pytest.mark.integration


# ---------------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------------
def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def seed(app, n: int, *, soft_deleted: tuple[int, ...] = ()) -> None:
    """n articles with timestamps spread over the last 30 days, ending 1 hour ago."""
    with app.transaction():
        app.execute(
            """
            INSERT INTO public.articles (id, title, content, published_at, author_id,
                                         created_at, updated_at, deleted_at)
            SELECT g, 'title ' || g, 'content ' || g,
                   t, 1 + g %% 50, t, t,
                   CASE WHEN g = ANY(%(deleted)s::bigint[]) THEN t + interval '1 minute' END
            FROM generate_series(1, %(n)s::bigint) AS g,
                 LATERAL (SELECT now() - interval '30 days'
                                 + (interval '30 days' - interval '1 hour') * (g::float8 / %(n)s) AS t) AS ts
            """,
            {"n": n, "deleted": list(soft_deleted)},
        )
        app.execute("SELECT setval(pg_get_serial_sequence('public.articles', 'id'), %s)", (n,))


def full_backfill(source, warehouse, tmp_path: Path, chunk_size: int = 1000, backfill_id: str = "test") -> dict:
    backfill.plan_backfill(source, warehouse, backfill_id=backfill_id, chunk_size=chunk_size)
    backfill.run_backfill_chunks(source, warehouse, backfill_id=backfill_id, data_dir=tmp_path)
    return backfill.init_watermark(warehouse, backfill_id=backfill_id)


def run_hourly(source, warehouse, tmp_path: Path, run_id: str, params: dict | None = None) -> dict:
    """extract -> load_staging -> validate_staging -> merge -> data_quality, like the DAG."""
    started = utcnow()
    info = extract.run_extract(source, warehouse, run_id=run_id, params=params or {},
                               data_dir=tmp_path, now=started)
    info["load"] = load.load_csv_to_staging(warehouse, run_id=run_id, csv_path=info["csv_path"])
    quality.validate_staging(warehouse, run_id)
    info["merge"] = merge.run_hourly_merge(warehouse, run_id=run_id, extract_info=info,
                                                started_at=started)
    info["quality"] = quality.post_merge_checks(warehouse, run_id=run_id, log_id=info["merge"]["log_id"],
                                                extract_info=info, now=utcnow())
    return info


def one(conn, query: str, params=None):
    return conn.execute(query, params).fetchone()


def dim_row(warehouse, article_id: int):
    return one(warehouse, "SELECT title, updated_at, deleted_at, is_deleted, hard_deleted_detected_at "
                          "FROM dwh.dim_articles WHERE id = %s", (article_id,))


def watermark(warehouse):
    return one(warehouse, "SELECT wm_updated, wm_deleted FROM etl.watermark WHERE pipeline = 'articles'")


# ---------------------------------------------------------------------------------
# backfill
# ---------------------------------------------------------------------------------
def test_backfill_loads_every_row_including_soft_deleted(source_app, source, warehouse, tmp_path):
    seed(source_app, 2500, soft_deleted=(10, 20, 30))

    plan = backfill.plan_backfill(source, warehouse, backfill_id="t", chunk_size=1000)
    assert (plan["chunks_total"], plan["id_min"], plan["id_max"]) == (3, 1, 2500)

    result = backfill.run_backfill_chunks(source, warehouse, backfill_id="t", data_dir=tmp_path)
    assert result["chunks_remaining"] == 0 and result["rows_loaded_now"] == 2500

    wm = backfill.init_watermark(warehouse, backfill_id="t")
    assert wm["wm_updated"] == wm["source_started_at"] == wm["wm_deleted"]

    assert one(warehouse, "SELECT count(*), count(*) FILTER (WHERE is_deleted) FROM dwh.dim_articles") == (2500, 3)
    assert not list(tmp_path.rglob("*.csv")), "chunk CSV files are removed after a successful merge"

    verify = backfill.verify_backfill(source, warehouse, backfill_id="t")
    assert verify["warehouse_total"] == verify["source_total"] == 2500
    assert verify["duplicate_ids"] == 0


def test_backfill_resumes_after_interruption_without_duplicates(source_app, source, warehouse, tmp_path):
    seed(source_app, 2500)
    backfill.plan_backfill(source, warehouse, backfill_id="r", chunk_size=1000)

    first = backfill.run_backfill_chunks(source, warehouse, backfill_id="r", data_dir=tmp_path, max_chunks=1)
    assert first["chunks_remaining"] == 2
    with pytest.raises(BackfillIncompleteError):
        backfill.init_watermark(warehouse, backfill_id="r")

    again = backfill.plan_backfill(source, warehouse, backfill_id="r", chunk_size=1000)
    assert again["resumed"] and again["chunks_done"] == 1

    rest = backfill.run_backfill_chunks(source, warehouse, backfill_id="r", data_dir=tmp_path)
    assert (rest["chunks_done_now"], rest["chunks_remaining"]) == (2, 0)

    # Redo an already-merged chunk, as a crash right before COMMIT would: no change.
    warehouse.execute("UPDATE etl.backfill_progress SET status = 'pending' WHERE backfill_id = 'r' AND chunk_no = 1")
    redo = backfill.run_backfill_chunks(source, warehouse, backfill_id="r", data_dir=tmp_path)
    assert redo["chunks_done_now"] == 1
    last = one(warehouse, "SELECT rows_inserted, rows_updated, rows_unchanged FROM etl.run_log "
                          "WHERE job = 'backfill' ORDER BY log_id DESC LIMIT 1")
    assert last == (0, 0, 1000)
    assert one(warehouse, "SELECT count(*), count(DISTINCT id) FROM dwh.dim_articles") == (2500, 2500)


def test_watermark_starts_at_backfill_start_so_changes_during_backfill_are_not_lost(
        source_app, source, warehouse, tmp_path):
    seed(source_app, 2000)
    backfill.plan_backfill(source, warehouse, backfill_id="d", chunk_size=1000)
    backfill.run_backfill_chunks(source, warehouse, backfill_id="d", data_dir=tmp_path, max_chunks=1)
    # The application edits a row of the chunk that was already copied.
    with source_app.transaction():
        source_app.execute("UPDATE public.articles SET title = 'edited during backfill', updated_at = now() WHERE id = 5")
    backfill.run_backfill_chunks(source, warehouse, backfill_id="d", data_dir=tmp_path)
    backfill.init_watermark(warehouse, backfill_id="d")
    assert dim_row(warehouse, 5)[0] == "title 5"  # the backfill copy is stale ...

    run_hourly(source, warehouse, tmp_path, "h1")
    assert dim_row(warehouse, 5)[0] == "edited during backfill"  # ... and the first hourly run fixes it


# ---------------------------------------------------------------------------------
# incremental
# ---------------------------------------------------------------------------------
def test_scheduled_run_requires_the_watermark(source_app, source, warehouse, tmp_path):
    seed(source_app, 10)
    with pytest.raises(WatermarkMissingError):
        extract.run_extract(source, warehouse, run_id="x", params={}, data_dir=tmp_path, now=utcnow())


def test_empty_batch_keeps_the_watermark(source_app, source, warehouse, tmp_path):
    seed(source_app, 500)
    full_backfill(source, warehouse, tmp_path)
    before = watermark(warehouse)

    info = run_hourly(source, warehouse, tmp_path, "h-empty")
    assert info["rows_extracted"] == 0
    assert watermark(warehouse) == before
    assert info["quality"]["status"] == "success"


def test_incremental_run_applies_insert_update_and_soft_delete(source_app, source, warehouse, tmp_path):
    seed(source_app, 1500)
    full_backfill(source, warehouse, tmp_path)
    wm_before = watermark(warehouse)

    with source_app.transaction():
        source_app.execute("UPDATE public.articles SET title = 'edited', updated_at = now() WHERE id = 5")
        # Soft delete as the application does it: updated_at is NOT changed.
        source_app.execute("UPDATE public.articles SET deleted_at = now() WHERE id = 6")
        source_app.execute("INSERT INTO public.articles (title, content, published_at, author_id) "
                           "VALUES ('new a', 'x', now(), 1), ('new b', 'y', now(), 2)")

    info = run_hourly(source, warehouse, tmp_path, "h1")
    m = info["merge"]
    assert info["rows_extracted"] == 4
    assert (m["inserted"], m["updated"], m["unchanged"], m["soft_deleted"]) == (2, 2, 0, 1)

    assert dim_row(warehouse, 5)[0] == "edited"
    title, _, deleted_at, is_deleted, hard = dim_row(warehouse, 6)
    assert deleted_at is not None and is_deleted and hard is None
    assert info["quality"]["warehouse_total"] == info["quality"]["source_total"] == 1502
    assert info["quality"]["warehouse_active"] == info["quality"]["source_active"] == 1501

    wm_after = watermark(warehouse)
    assert wm_after[0] > wm_before[0] and wm_after[1] > wm_before[1]
    src_max = one(source, "SELECT max(updated_at), max(deleted_at) FROM public.articles")
    assert wm_after == src_max


def test_rerunning_the_same_run_creates_no_duplicates_and_changes_nothing(source_app, source, warehouse, tmp_path):
    seed(source_app, 800)
    full_backfill(source, warehouse, tmp_path)
    with source_app.transaction():
        source_app.execute("UPDATE public.articles SET title = 'edited', updated_at = now() WHERE id IN (1, 2, 3)")

    first = run_hourly(source, warehouse, tmp_path, "articles_hourly__scheduled__x")
    second = run_hourly(source, warehouse, tmp_path, "articles_hourly__scheduled__x")

    assert (first["merge"]["inserted"], first["merge"]["updated"]) == (0, 3)
    assert (second["merge"]["inserted"], second["merge"]["updated"], second["merge"]["unchanged"]) == (0, 0, 3)
    assert one(warehouse, "SELECT count(*), count(DISTINCT id) FROM dwh.dim_articles") == (800, 800)
    assert one(warehouse, "SELECT count(*) FROM etl.run_log WHERE run_id = 'articles_hourly__scheduled__x'")[0] == 2


def test_manual_window_rerun_is_idempotent_and_keeps_the_watermark(source_app, source, warehouse, tmp_path):
    seed(source_app, 800)
    full_backfill(source, warehouse, tmp_path)
    t0 = utcnow() - timedelta(minutes=1)
    with source_app.transaction():
        source_app.execute("UPDATE public.articles SET title = 'edited', updated_at = now() WHERE id IN (7, 8)")
    run_hourly(source, warehouse, tmp_path, "h1")
    wm = watermark(warehouse)

    params = {"start_time": t0.isoformat(), "end_time": (utcnow() + timedelta(seconds=1)).isoformat()}
    info = run_hourly(source, warehouse, tmp_path, "manual-1", params)
    assert info["mode"] == "manual" and info["rows_extracted"] == 2
    assert (info["merge"]["inserted"], info["merge"]["updated"], info["merge"]["unchanged"]) == (0, 0, 2)
    assert watermark(warehouse) == wm
    assert one(warehouse, "SELECT wm_updated_after FROM etl.run_log WHERE run_id = 'manual-1'")[0] is None


def test_invalid_manual_window_is_rejected(source_app, source, warehouse, tmp_path):
    with pytest.raises(InvalidWindowError):
        extract.run_extract(source, warehouse, run_id="m", params={"start_time": "2026-01-01T00:00:00Z"},
                            data_dir=tmp_path, now=utcnow())


def test_older_version_never_overwrites_newer(source_app, source, warehouse, tmp_path):
    seed(source_app, 100)
    full_backfill(source, warehouse, tmp_path)
    title, updated_at, *_ = dim_row(warehouse, 1)

    csv = tmp_path / "stale.csv"
    csv.write_text(
        "id,title,content,published_at,author_id,created_at,updated_at,deleted_at\n"
        f"1,stale title,c,{updated_at - timedelta(days=60)},1,"
        f"{updated_at - timedelta(days=60)},{updated_at - timedelta(days=1)},\n"
    )
    load.load_csv_to_staging(warehouse, run_id="stale", csv_path=csv)
    with warehouse.transaction(), warehouse.cursor() as cur:
        counts = merge.merge_batch(cur, "stale")
    assert (counts["updated"], counts["unchanged"]) == (0, 1)
    assert dim_row(warehouse, 1)[0] == title


def test_lookback_catches_late_commits_and_reconcile_catches_older_ones(source_app, source, warehouse, tmp_path):
    seed(source_app, 300)
    full_backfill(source, warehouse, tmp_path)
    with source_app.transaction():
        source_app.execute("UPDATE public.articles SET title = 'edited', updated_at = now() WHERE id = 1")
    run_hourly(source, warehouse, tmp_path, "h1")
    wm_updated = watermark(warehouse)[0]

    # Committed after h1, but with timestamps from before the watermark (long transactions).
    with source_app.transaction():
        source_app.execute(
            "INSERT INTO public.articles (id, title, content, author_id, created_at, updated_at) VALUES "
            "(1001, 'late 5 min', 'x', 1, %(a)s, %(a)s), (1002, 'late 30 min', 'x', 1, %(b)s, %(b)s)",
            {"a": wm_updated - timedelta(minutes=5), "b": wm_updated - timedelta(minutes=30)},
        )
    run_hourly(source, warehouse, tmp_path, "h2")
    assert dim_row(warehouse, 1001) is not None, "inside the 15-minute lookback: loaded"
    assert dim_row(warehouse, 1002) is None, "outside the lookback: missed by the hourly run"

    result = reconcile.run_reconcile(source, warehouse, run_id="rec", now=utcnow(), bucket_sizes=(1000, 100))
    assert result["missing_reloaded"] == 1
    assert dim_row(warehouse, 1002)[0] == "late 30 min"


# ---------------------------------------------------------------------------------
# data quality and locking
# ---------------------------------------------------------------------------------
def test_validate_staging_rejects_a_bad_batch(warehouse):
    warehouse.execute(
        "INSERT INTO staging.articles (run_id, id, title, content, author_id, created_at, updated_at) "
        "VALUES ('bad', 1, 't', 'c', 1, now(), now() - interval '1 day')"
    )
    with pytest.raises(DataQualityError, match="updated_before_created"):
        quality.validate_staging(warehouse, "bad")


def test_pipeline_lock_is_exclusive(warehouse):
    other = psycopg.connect(**_warehouse_params(warehouse), autocommit=True)
    try:
        other.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
        with pytest.raises(LockBusyError):
            with warehouse.transaction(), warehouse.cursor() as cur:
                acquire_pipeline_lock(cur, timedelta(milliseconds=300))
        other.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
        with warehouse.transaction(), warehouse.cursor() as cur:
            acquire_pipeline_lock(cur, timedelta(milliseconds=300))
    finally:
        other.close()


def _warehouse_params(conn) -> dict:
    info = conn.info
    return {"host": info.host, "port": info.port, "user": info.user,
            "password": info.password, "dbname": info.dbname}


# ---------------------------------------------------------------------------------
# reconcile and cleanup
# ---------------------------------------------------------------------------------
def test_reconcile_flags_hard_deletes_reloads_missing_and_fixes_status(source_app, source, warehouse, tmp_path):
    seed(source_app, 3000)
    full_backfill(source, warehouse, tmp_path)

    with source_app.transaction():
        source_app.execute("DELETE FROM public.articles WHERE id = 7")                        # hard delete
        source_app.execute("UPDATE public.articles SET deleted_at = now() - interval '2 days' "
                           "WHERE id = 9")                                                  # old status change
        source_app.execute("UPDATE public.articles SET deleted_at = now() WHERE id = 2500")  # in flight
    warehouse.execute("DELETE FROM dwh.dim_articles WHERE id = 8")                           # lost row

    r = reconcile.run_reconcile(source, warehouse, run_id="rec1", now=utcnow(), bucket_sizes=(1000, 100))
    assert (r["hard_deleted_flagged"], r["missing_reloaded"], r["status_corrected"], r["in_flight_skipped"]) \
        == (1, 1, 1, 1)

    _, _, _, is_deleted, hard = dim_row(warehouse, 7)
    assert is_deleted and hard is not None
    assert dim_row(warehouse, 8) is not None
    assert dim_row(warehouse, 9)[2] is not None and dim_row(warehouse, 9)[3]
    assert dim_row(warehouse, 2500)[3] is False  # left for the hourly run

    log = one(warehouse, "SELECT status, rows_hard_deleted, rows_reloaded, rows_soft_deleted "
                         "FROM etl.run_log WHERE run_id = 'rec1'")
    assert log == ("success_with_warnings", 1, 1, 1)

    again = reconcile.run_reconcile(source, warehouse, run_id="rec2", now=utcnow(), bucket_sizes=(1000, 100))
    assert (again["hard_deleted_flagged"], again["missing_reloaded"], again["status_corrected"]) == (0, 0, 0)

    run_hourly(source, warehouse, tmp_path, "h1")
    assert dim_row(warehouse, 2500)[3] is True
    final = reconcile.run_reconcile(source, warehouse, run_id="rec3", now=utcnow(), bucket_sizes=(1000, 100))
    assert final["in_flight_skipped"] == 0 and final["buckets_mismatched"] == 0
    assert final["warehouse_total"] == final["source_total"] == 2999


def test_restore_without_updated_at_change_is_fixed_by_reconcile(source_app, source, warehouse, tmp_path):
    seed(source_app, 200, soft_deleted=(50,))
    full_backfill(source, warehouse, tmp_path)
    with source_app.transaction():
        source_app.execute("UPDATE public.articles SET deleted_at = NULL WHERE id = 50")
    run_hourly(source, warehouse, tmp_path, "h1")
    assert dim_row(warehouse, 50)[3] is True  # hourly cannot see it: no timestamp moved

    r = reconcile.run_reconcile(source, warehouse, run_id="rec", now=utcnow(), bucket_sizes=(1000, 100))
    assert r["status_corrected"] == 1
    assert dim_row(warehouse, 50)[3] is False


def test_cleanup_deletes_only_old_merged_staging_rows(warehouse, tmp_path):
    warehouse.execute(
        "INSERT INTO staging.articles (run_id, id, merged_at) VALUES "
        "('old', 1, now() - interval '8 days'), ('recent', 1, now() - interval '1 day'), ('failed', 1, NULL)"
    )
    assert cleanup.cleanup_staging(warehouse) == 1
    remaining = {r[0] for r in warehouse.execute("SELECT run_id FROM staging.articles").fetchall()}
    assert remaining == {"recent", "failed"}
