"""Helpers for etl.run_log (append-only audit of every merge and reconcile)."""

from __future__ import annotations

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

_ALLOWED = {
    "run_id", "job", "mode", "status", "window_start", "window_end",
    "wm_updated_before", "wm_deleted_before", "wm_updated_after", "wm_deleted_after",
    "rows_extracted", "rows_inserted", "rows_updated", "rows_unchanged",
    "rows_soft_deleted", "rows_restored", "rows_hard_deleted", "rows_reloaded",
    "source_total", "source_active", "warehouse_total", "warehouse_active",
    "message", "details", "started_at", "finished_at",
}


def _values(fields: dict) -> dict:
    unknown = set(fields) - _ALLOWED
    if unknown:
        raise ValueError(f"unknown etl.run_log columns: {sorted(unknown)}")
    out = dict(fields)
    if "details" in out:
        out["details"] = Jsonb(out["details"] or {})
    return out


def insert_run_log(cur: psycopg.Cursor, **fields) -> int:
    f = _values(fields)
    query = sql.SQL("INSERT INTO etl.run_log ({cols}) VALUES ({vals}) RETURNING log_id").format(
        cols=sql.SQL(", ").join(sql.Identifier(k) for k in f),
        vals=sql.SQL(", ").join(sql.Placeholder(k) for k in f),
    )
    return cur.execute(query, f).fetchone()[0]


def update_run_log(cur: psycopg.Cursor, log_id: int, *, merge_details: dict | None = None,
                   **fields) -> None:
    """Update columns of one run_log row. ``merge_details`` is merged into ``details``."""
    f = _values(fields)
    sets = [sql.SQL("{} = {}").format(sql.Identifier(k), sql.Placeholder(k)) for k in f]
    if merge_details:
        sets.append(sql.SQL("details = details || {}").format(sql.Placeholder("_merge_details")))
        f["_merge_details"] = Jsonb(merge_details)
    sets.append(sql.SQL("finished_at = now()"))
    f["_log_id"] = log_id
    query = sql.SQL("UPDATE etl.run_log SET {sets} WHERE log_id = {id}").format(
        sets=sql.SQL(", ").join(sets), id=sql.Placeholder("_log_id")
    )
    cur.execute(query, f)
