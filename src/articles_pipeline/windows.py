"""Which source rows an incremental run reads.

Two modes, chosen from the DAG params:

* scheduled (no start_time/end_time): read every row changed after the watermark,
  minus the lookback:
      updated_at > wm_updated - lookback  OR  deleted_at > wm_deleted - lookback
  The merge then moves the watermark forward.

* manual (start_time and end_time given): re-read a fixed half-open window
      [start_time, end_time) on updated_at OR deleted_at
  and never touch the watermark. Used to rerun an already-loaded period.

Pure Python, no database access, so it is unit-tested directly.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Mapping

from articles_pipeline.config import LOOKBACK, MAX_MANUAL_WINDOW
from articles_pipeline.errors import InvalidWindowError, WatermarkMissingError

SCHEDULED = "scheduled"
MANUAL = "manual"

# Allow a little clock difference between the Airflow worker and the database.
_FUTURE_TOLERANCE = timedelta(minutes=5)


@dataclass(frozen=True)
class Watermark:
    wm_updated: datetime
    wm_deleted: datetime


@dataclass(frozen=True)
class ExtractWindow:
    mode: str
    # scheduled mode: exclusive lower bounds
    updated_after: datetime | None = None
    deleted_after: datetime | None = None
    # manual mode: [start, end)
    start: datetime | None = None
    end: datetime | None = None

    def as_dict(self) -> dict:
        def iso(v: datetime | None) -> str | None:
            return v.isoformat() if v else None

        return {
            "mode": self.mode,
            "updated_after": iso(self.updated_after),
            "deleted_after": iso(self.deleted_after),
            "start": iso(self.start),
            "end": iso(self.end),
        }

    @property
    def log_start(self) -> datetime | None:
        """Lower bound written to etl.run_log.window_start."""
        return self.start if self.mode == MANUAL else self.updated_after

    @property
    def log_end(self) -> datetime | None:
        return self.end if self.mode == MANUAL else None


def parse_timestamp(value: str, name: str) -> datetime:
    """Parse an ISO 8601 timestamp. A value without an offset is taken as UTC."""
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        ts = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InvalidWindowError(
            f"{name}={value!r} is not an ISO 8601 timestamp, e.g. 2026-11-29T10:00:00+00:00"
        ) from exc
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts


def _param(params: Mapping, key: str) -> str | None:
    value = params.get(key)
    if value is None:
        return None
    value = str(value).strip()
    return value or None


def resolve_window(
    params: Mapping,
    watermark: Watermark | None,
    *,
    now: datetime,
    lookback: timedelta = LOOKBACK,
    max_manual_window: timedelta = MAX_MANUAL_WINDOW,
) -> ExtractWindow:
    start_raw = _param(params, "start_time")
    end_raw = _param(params, "end_time")

    if start_raw or end_raw:
        if not (start_raw and end_raw):
            raise InvalidWindowError("a manual rerun needs both start_time and end_time")
        start = parse_timestamp(start_raw, "start_time")
        end = parse_timestamp(end_raw, "end_time")
        if start >= end:
            raise InvalidWindowError(f"start_time ({start}) must be before end_time ({end})")
        if end > now + _FUTURE_TOLERANCE:
            raise InvalidWindowError(f"end_time ({end}) is in the future (now is {now})")
        if end - start > max_manual_window:
            raise InvalidWindowError(
                f"manual window of {end - start} is longer than {max_manual_window}; "
                "use the articles_backfill DAG for large reloads"
            )
        return ExtractWindow(mode=MANUAL, start=start, end=end)

    if watermark is None:
        raise WatermarkMissingError(
            "etl.watermark has no row yet. Run the articles_backfill DAG first; it loads "
            "the history and initialises the watermark."
        )
    return ExtractWindow(
        mode=SCHEDULED,
        updated_after=watermark.wm_updated - lookback,
        deleted_after=watermark.wm_deleted - lookback,
    )
