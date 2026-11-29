"""Extract: source rows -> CSV file.

The file and the statistics that describe it are produced inside one REPEATABLE READ,
READ ONLY transaction, so they come from the same snapshot of the source. The file
is written as ``<name>.csv.part`` and renamed when complete, so a crash never leaves
a half-written file that looks finished.
"""

from __future__ import annotations

import logging
import os
import re
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg import sql

from articles_pipeline.config import PIPELINE_NAME, SOURCE_COLUMNS
from articles_pipeline.windows import SCHEDULED, ExtractWindow, Watermark, resolve_window

log = logging.getLogger(__name__)

_COLUMNS = sql.SQL(", ").join(sql.Identifier(c) for c in SOURCE_COLUMNS)


def iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def safe_name(run_id: str) -> str:
    """File-system-safe version of a run id.

    Airflow run ids contain ':' and '+', which are not allowed in file names on
    Windows bind mounts.
    """
    return re.sub(r"[^A-Za-z0-9._-]+", "_", run_id).strip("_")


def window_predicate(window: ExtractWindow) -> sql.Composable:
    if window.mode == SCHEDULED:
        return sql.SQL("(updated_at > {u} OR deleted_at > {d})").format(
            u=sql.Literal(window.updated_after), d=sql.Literal(window.deleted_after)
        )
    return sql.SQL(
        "((updated_at >= {s} AND updated_at < {e}) OR (deleted_at >= {s} AND deleted_at < {e}))"
    ).format(s=sql.Literal(window.start), e=sql.Literal(window.end))


def id_range_predicate(id_from: int, id_to: int) -> sql.Composable:
    return sql.SQL("id BETWEEN {lo} AND {hi}").format(
        lo=sql.Literal(int(id_from)), hi=sql.Literal(int(id_to))
    )


def read_watermark(warehouse: psycopg.Connection, pipeline: str = PIPELINE_NAME) -> Watermark | None:
    row = warehouse.execute(
        "SELECT wm_updated, wm_deleted FROM etl.watermark WHERE pipeline = %s", (pipeline,)
    ).fetchone()
    return Watermark(*row) if row else None


def copy_to_csv(
    source: psycopg.Connection,
    predicate: sql.Composable,
    csv_path: Path,
    *,
    with_source_totals: bool = True,
) -> dict:
    """Write the rows matching ``predicate`` to ``csv_path`` (with a header line)."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    part = csv_path.with_name(csv_path.name + ".part")

    copy_sql = sql.SQL(
        "COPY (SELECT {cols} FROM public.articles WHERE {pred} ORDER BY id) "
        "TO STDOUT WITH (FORMAT csv, HEADER true)"
    ).format(cols=_COLUMNS, pred=predicate)
    batch_sql = sql.SQL(
        "SELECT count(*), max(updated_at), max(deleted_at) FROM public.articles WHERE {pred}"
    ).format(pred=predicate)

    with source.transaction(), source.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        snapshot_at = cur.execute("SELECT now()").fetchone()[0]

        with open(part, "wb") as f, cur.copy(copy_sql) as copy:
            for chunk in copy:
                f.write(chunk)

        rows, batch_max_updated, batch_max_deleted = cur.execute(batch_sql).fetchone()

        totals = {}
        if with_source_totals:
            total, active, src_max_updated, src_max_deleted = cur.execute(
                "SELECT count(*), count(*) FILTER (WHERE deleted_at IS NULL), "
                "       max(updated_at), max(deleted_at) FROM public.articles"
            ).fetchone()
            totals = {
                "source_total": total,
                "source_active": active,
                "source_max_updated_at": iso(src_max_updated),
                "source_max_deleted_at": iso(src_max_deleted),
            }

    os.replace(part, csv_path)
    return {
        "csv_path": str(csv_path),
        "rows_extracted": rows,
        "snapshot_at": iso(snapshot_at),
        "batch_max_updated_at": iso(batch_max_updated),
        "batch_max_deleted_at": iso(batch_max_deleted),
        **totals,
    }


def run_extract(
    source: psycopg.Connection,
    warehouse: psycopg.Connection,
    *,
    run_id: str,
    params: dict,
    data_dir: Path,
    now: datetime,
) -> dict:
    """Hourly extract task. Returns a small, JSON-serialisable dict for XCom."""
    watermark = read_watermark(warehouse)
    window = resolve_window(params or {}, watermark, now=now)
    csv_path = Path(data_dir) / "articles" / "hourly" / f"{safe_name(run_id)}.csv"

    stats = copy_to_csv(source, window_predicate(window), csv_path)
    log.info(
        "extract %s: mode=%s rows=%s window=%s file=%s",
        run_id, window.mode, stats["rows_extracted"], window.as_dict(), csv_path,
    )
    return {
        "run_id": run_id,
        "mode": window.mode,
        "window": window.as_dict(),
        "window_start": iso(window.log_start),
        "window_end": iso(window.log_end),
        "watermark_before": {
            "wm_updated": iso(watermark.wm_updated) if watermark else None,
            "wm_deleted": iso(watermark.wm_deleted) if watermark else None,
        },
        **stats,
    }
