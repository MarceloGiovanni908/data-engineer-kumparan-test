"""The DAG files import cleanly and keep the agreed settings."""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

DAGS_DIR = Path(os.environ.get("DAGS_DIR", Path(__file__).resolve().parents[2] / "dags"))


@pytest.fixture(scope="module")
def dagbag():
    from airflow.models import DagBag  # Airflow 3.3: airflow.dag_processing.dagbag.DagBag

    # Example DAGs are excluded by AIRFLOW__CORE__LOAD_EXAMPLES=false (docker-compose.yaml).
    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags(dagbag):
    assert set(dagbag.dag_ids) == {"articles_hourly", "articles_backfill", "articles_reconcile_daily"}


def _downstream_chain(dag) -> list[str]:
    order, task = [], dag.roots[0]
    while True:
        order.append(task.task_id)
        if not task.downstream_list:
            return order
        task = task.downstream_list[0]


def test_hourly_dag(dagbag):
    dag = dagbag.dags["articles_hourly"]
    assert dag.schedule == "@hourly"
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert set(dag.params.keys()) == {"start_time", "end_time"}
    assert _downstream_chain(dag) == ["extract", "load_staging", "validate_staging", "merge", "data_quality"]
    for task in dag.tasks:
        assert task.retries == 3
        assert task.retry_delay == timedelta(minutes=1)
        assert task.retry_exponential_backoff == 2.0
        assert task.on_failure_callback


def test_backfill_dag(dagbag):
    dag = dagbag.dags["articles_backfill"]
    assert dag.schedule is None
    assert dag.max_active_runs == 1
    assert dag.params["backfill_id"] == "initial"
    assert dag.params["chunk_size"] == 50_000
    assert set(dag.task_ids) == {"plan", "load_chunks", "init_watermark", "verify"}
    assert "load_chunks" in dag.get_task("init_watermark").upstream_task_ids
    assert "init_watermark" in dag.get_task("verify").upstream_task_ids


def test_reconcile_dag(dagbag):
    dag = dagbag.dags["articles_reconcile_daily"]
    assert dag.schedule == "@daily"
    assert dag.catchup is False
    assert _downstream_chain(dag) == ["reconcile", "cleanup"]
