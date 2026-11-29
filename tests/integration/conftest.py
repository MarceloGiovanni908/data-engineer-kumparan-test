"""Fixtures for the pipeline integration tests.

They run against source_test_db and warehouse_test_db (never the real databases),
with the same roles as production:
    source_app   app_writer on source_test_db   (plays the application)
    source       etl_reader on source_test_db   (what the extract uses)
    warehouse    etl_writer on warehouse_test_db

The DDL files are applied once per session (they are idempotent) and every table is
truncated before each test.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from articles_pipeline.db import conn_params_from_env, connect

ROOT = Path(__file__).resolve().parents[2]
SOURCE_TEST_DB = os.environ.get("SOURCE_TEST_DB", "source_test_db")
WAREHOUSE_TEST_DB = os.environ.get("WAREHOUSE_TEST_DB", "warehouse_test_db")


def _connect(conn_id: str, dbname: str):
    try:
        params = conn_params_from_env(conn_id, dbname)
    except KeyError as exc:
        pytest.skip(str(exc))
    return connect(params, application_name="pytest")


@pytest.fixture(scope="session")
def _session_conns():
    app = _connect("source_app_db", SOURCE_TEST_DB)
    reader = _connect("source_db", SOURCE_TEST_DB)
    wh = _connect("warehouse_db", WAREHOUSE_TEST_DB)
    app.execute((ROOT / "sql/source/001_articles.sql").read_text())
    wh.execute((ROOT / "sql/warehouse/001_schema.sql").read_text())
    yield app, reader, wh
    for c in (app, reader, wh):
        c.close()


@pytest.fixture
def conns(_session_conns):
    app, reader, wh = _session_conns
    app.execute("TRUNCATE public.articles RESTART IDENTITY")
    wh.execute(
        "TRUNCATE dwh.dim_articles, staging.articles, etl.watermark, etl.run_log, "
        "etl.backfill_progress, etl.backfill_run RESTART IDENTITY"
    )
    return _session_conns


@pytest.fixture
def source_app(conns):
    return conns[0]


@pytest.fixture
def source(conns):
    return conns[1]


@pytest.fixture
def warehouse(conns):
    return conns[2]
