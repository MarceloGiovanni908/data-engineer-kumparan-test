"""
### articles_backfill

One-off historical load (2016 to now) in id-range chunks. Trigger manually.

`plan -> load_chunks -> init_watermark -> verify`

* **plan**: reads the source clock, `min(id)`, `max(id)` and `count(*)`, and records
  one row per chunk in `etl.backfill_progress`.
* **load_chunks**: for each pending chunk: extract (soft-deleted rows included) ->
  staging -> merge, with the chunk marked `done` in the same transaction as the merge.
  If the task fails, a retry (or a new trigger with the same `backfill_id`)
  continues from the first pending chunk.
* **init_watermark**: sets `etl.watermark` to the source time at which the backfill
  started, so the first hourly run picks up everything that changed meanwhile.
* **verify**: compares source and warehouse counts.

Pause `articles_hourly` while this runs.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, task

from articles_pipeline import airflow_tasks as t
from articles_pipeline.config import DEFAULT_CHUNK_SIZE, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": t.record_task_failure,
}


@dag(
    dag_id="articles_backfill",
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "backfill_id": Param(
            "initial", type="string", pattern="^[A-Za-z0-9_-]+$",
            description="Name of this backfill. Trigger again with the same name to resume.",
        ),
        "chunk_size": Param(
            DEFAULT_CHUNK_SIZE, type="integer", minimum=MIN_CHUNK_SIZE, maximum=MAX_CHUNK_SIZE,
            description="Ids per chunk (one transaction per chunk). Only used when planning.",
        ),
    },
    tags=["articles", "backfill"],
    doc_md=__doc__,
)
def articles_backfill():
    @task(execution_timeout=timedelta(minutes=10))
    def plan() -> dict:
        return t.backfill_plan()

    @task(execution_timeout=timedelta(hours=4))
    def load_chunks(plan_info: dict) -> dict:
        return t.backfill_load_chunks(plan_info)

    @task(execution_timeout=timedelta(minutes=10))
    def init_watermark(info: dict) -> dict:
        return t.backfill_init_watermark(info)

    @task(execution_timeout=timedelta(minutes=30))
    def verify(info: dict) -> dict:
        return t.backfill_verify(info)

    verify(init_watermark(load_chunks(plan())))


articles_backfill()
