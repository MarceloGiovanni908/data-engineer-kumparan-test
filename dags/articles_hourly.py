"""
### articles_hourly

Incremental load of `source_db.public.articles` into `warehouse_db.dwh.dim_articles`,
every hour.

`extract -> load_staging -> validate_staging -> merge -> data_quality`

* **extract**: reads rows with `updated_at > wm_updated - 15 min OR deleted_at > wm_deleted - 15 min`
  (one REPEATABLE READ snapshot) into a CSV file under `./data/articles/hourly/`.
* **load_staging**: COPY the file into `staging.articles` under this run's id
  (upsert on `(run_id, id)`).
* **validate_staging**: critical checks on the batch (NULL id / required columns,
  `updated_at < created_at`). Failing stops the run before anything reaches the warehouse.
* **merge**: guarded upsert into `dwh.dim_articles` + watermark (`GREATEST`) + `etl.run_log`,
  in one transaction under the pipeline advisory lock.
* **data_quality**: batch completeness, duplicates, count comparison and freshness.

**Manual rerun of a window**: trigger with params `start_time` and `end_time`
(ISO 8601, UTC if no offset). The window `[start_time, end_time)` is re-read on
`updated_at` or `deleted_at`; the watermark is not touched.

Run `articles_backfill` once before un-pausing this DAG; without a watermark the
extract fails on purpose.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import Param, dag, task

from articles_pipeline import airflow_tasks as t

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    # Delay doubles each retry: about 1, 2, 4 minutes (Airflow adds some jitter).
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": t.record_task_failure,
}


@dag(
    dag_id="articles_hourly",
    schedule="@hourly",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "start_time": Param(
            None, type=["null", "string"],
            description="Manual rerun only: window start, e.g. 2026-11-29T03:00:00+00:00. "
                        "Leave empty for a normal watermark-based run.",
        ),
        "end_time": Param(
            None, type=["null", "string"],
            description="Manual rerun only: window end (exclusive).",
        ),
    },
    tags=["articles", "incremental"],
    doc_md=__doc__,
)
def articles_hourly():
    @task
    def extract() -> dict:
        return t.hourly_extract()

    @task
    def load_staging(info: dict) -> dict:
        return t.hourly_load(info)

    @task
    def validate_staging(info: dict) -> dict:
        return t.hourly_validate(info)

    @task
    def merge(info: dict) -> dict:
        return t.hourly_merge(info)

    @task
    def data_quality(info: dict) -> dict:
        return t.hourly_quality(info)

    data_quality(merge(validate_staging(load_staging(extract()))))


articles_hourly()
