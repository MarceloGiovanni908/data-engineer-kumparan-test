"""
### articles_reconcile_daily

Daily consistency check between source and warehouse.

`reconcile -> cleanup`

* **reconcile**: compares ids and delete status with hash buckets (100k ids, then 1k,
  then row by row) and:
  * flags ids that no longer exist in the source: `hard_deleted_detected_at = now()`,
    `is_deleted = TRUE` (hard-delete sync);
  * reloads ids that exist in the source but not in the warehouse (warning);
  * corrects delete-status drift that the incremental run cannot see.
  Differences the next hourly run will pick up anyway are left alone.
* **cleanup**: deletes merged staging rows and CSV files older than 7 days.

Runs at 00:00 UTC (07:00 WIB). Trigger it manually to demonstrate a hard delete.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, task

from articles_pipeline import airflow_tasks as t

default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=10),
    "on_failure_callback": t.record_task_failure,
}


@dag(
    dag_id="articles_reconcile_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["articles", "reconcile", "hard-delete"],
    doc_md=__doc__,
)
def articles_reconcile_daily():
    @task(execution_timeout=timedelta(hours=1))
    def reconcile() -> dict:
        return t.reconcile_run()

    @task(execution_timeout=timedelta(minutes=30))
    def cleanup() -> dict:
        return t.cleanup_run()

    reconcile() >> cleanup()


articles_reconcile_daily()
