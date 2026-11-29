"""Pure logic: window resolution, chunk planning, reconcile classification."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from articles_pipeline.backfill import plan_chunks
from articles_pipeline.errors import InvalidWindowError, WatermarkMissingError
from articles_pipeline.extract import safe_name
from articles_pipeline.reconcile import classify_differences
from articles_pipeline.runlog import _values
from articles_pipeline.windows import MANUAL, SCHEDULED, Watermark, parse_timestamp, resolve_window

pytestmark = pytest.mark.unit

NOW = datetime(2026, 11, 29, 10, 0, tzinfo=timezone.utc)
WM = Watermark(datetime(2026, 11, 29, 9, 0, tzinfo=timezone.utc),
               datetime(2026, 11, 29, 8, 0, tzinfo=timezone.utc))


# --- windows --------------------------------------------------------------------
def test_scheduled_window_subtracts_the_lookback_from_both_watermarks():
    w = resolve_window({}, WM, now=NOW)
    assert w.mode == SCHEDULED
    assert w.updated_after == datetime(2026, 11, 29, 8, 45, tzinfo=timezone.utc)
    assert w.deleted_after == datetime(2026, 11, 29, 7, 45, tzinfo=timezone.utc)


def test_scheduled_window_needs_a_watermark():
    with pytest.raises(WatermarkMissingError):
        resolve_window({}, None, now=NOW)


@pytest.mark.parametrize("params", [{"start_time": None, "end_time": None}, {"start_time": " ", "end_time": ""}])
def test_empty_params_mean_scheduled(params):
    assert resolve_window(params, WM, now=NOW).mode == SCHEDULED


def test_manual_window_ignores_the_watermark():
    w = resolve_window({"start_time": "2026-11-29T07:00:00+07:00", "end_time": "2026-11-29T01:00:00Z"},
                       None, now=NOW)
    assert w.mode == MANUAL
    assert w.start == datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc)
    assert w.end == datetime(2026, 11, 29, 1, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "params, message",
    [
        ({"start_time": "2026-11-29T00:00:00Z"}, "both"),
        ({"end_time": "2026-11-29T00:00:00Z"}, "both"),
        ({"start_time": "2026-11-29T02:00:00Z", "end_time": "2026-11-29T01:00:00Z"}, "before"),
        ({"start_time": "2026-11-29T09:00:00Z", "end_time": "2026-11-29T12:00:00Z"}, "future"),
        ({"start_time": "2026-09-01T00:00:00Z", "end_time": "2026-11-29T00:00:00Z"}, "longer"),
        ({"start_time": "yesterday", "end_time": "2026-11-29T00:00:00Z"}, "ISO 8601"),
    ],
)
def test_invalid_manual_windows(params, message):
    with pytest.raises(InvalidWindowError, match=message):
        resolve_window(params, WM, now=NOW)


def test_timestamp_without_offset_is_utc():
    assert parse_timestamp("2026-11-29 10:00", "x") == NOW


# --- chunks ---------------------------------------------------------------------
def test_chunks_cover_the_range_without_gaps_or_overlaps():
    assert plan_chunks(1, 250, 100) == [(1, 1, 100), (2, 101, 200), (3, 201, 250)]
    assert plan_chunks(1, 200, 100) == [(1, 1, 100), (2, 101, 200)]
    assert plan_chunks(7, 7, 100) == [(1, 7, 7)]


def test_chunks_for_an_empty_table():
    assert plan_chunks(None, None, 50_000) == []


def test_chunk_size_must_be_positive():
    with pytest.raises(ValueError):
        plan_chunks(1, 10, 0)


def test_one_million_ids_in_fifty_thousand_chunks():
    chunks = plan_chunks(1, 1_000_000, 50_000)
    assert len(chunks) == 20 and chunks[-1] == (20, 950_001, 1_000_000)


# --- reconcile ------------------------------------------------------------------
def test_classify_differences():
    old = datetime(2026, 11, 1, tzinfo=timezone.utc)
    new = NOW
    cutoff = NOW - timedelta(hours=1)
    source = {
        1: (old, None),   # identical
        2: (old, None),   # missing in warehouse, old -> missing
        3: (new, None),   # missing in warehouse, new -> in flight
        5: (old, old),    # soft-deleted long ago, warehouse active -> status mismatch
        6: (old, new),    # soft-deleted just now -> in flight
        7: (old, None),   # restored without an updated_at change -> status mismatch
        8: (new, None),   # restored with updated_at = now -> in flight
    }
    warehouse = {
        1: (old, None),
        4: (old, None),   # gone from the source -> hard deleted
        5: (old, None),
        6: (old, None),
        7: (old, old),
        8: (old, old),
    }
    d = classify_differences(source, warehouse, updated_after=cutoff, deleted_after=cutoff)
    assert d.hard_deleted == [4]
    assert d.missing == [2]
    assert d.status_mismatch == [5, 7]
    assert d.in_flight == [3, 6, 8]


# --- misc -----------------------------------------------------------------------
def test_safe_name_has_no_characters_windows_rejects():
    name = safe_name("articles_hourly__scheduled__2026-11-29T10:00:00+00:00")
    assert name == "articles_hourly__scheduled__2026-11-29T10_00_00_00_00"


def test_run_log_rejects_unknown_columns():
    with pytest.raises(ValueError):
        _values({"run_id": "x", "nope": 1})
