"""Database connections and the shared advisory lock.

All pipeline code uses psycopg 3 connections in autocommit mode, and every unit of
work runs inside an explicit ``with conn.transaction():`` block. That makes each
transaction boundary visible in the code.

Two ways to get a connection:

* inside an Airflow task: ``connect_airflow(conn_id)`` reads the Airflow connection
  (env var, UI or secrets backend) and opens a psycopg 3 connection;
* scripts and tests: ``connect_env(conn_id, dbname=...)`` parses the same
  ``AIRFLOW_CONN_<ID>`` environment variable directly, without Airflow.
"""

from __future__ import annotations

import json
import os
from datetime import timedelta
from urllib.parse import unquote, urlparse

import psycopg
import psycopg.errors

from articles_pipeline.config import ADVISORY_LOCK_KEY
from articles_pipeline.errors import LockBusyError

APPLICATION_NAME = "articles-pipeline"


def conn_params_from_env(conn_id: str, dbname: str | None = None) -> dict:
    """psycopg keyword arguments from an ``AIRFLOW_CONN_<ID>`` variable (JSON or URI)."""
    var = f"AIRFLOW_CONN_{conn_id.upper()}"
    raw = os.environ.get(var)
    if not raw:
        raise KeyError(f"environment variable {var} is not set")
    raw = raw.strip()
    if raw.startswith("{"):
        c = json.loads(raw)
        params = {
            "host": c.get("host"),
            "port": int(c.get("port") or 5432),
            "user": c.get("login"),
            "password": c.get("password"),
            "dbname": c.get("schema"),
        }
    else:
        u = urlparse(raw)
        params = {
            "host": u.hostname,
            "port": u.port or 5432,
            "user": unquote(u.username or ""),
            "password": unquote(u.password or ""),
            "dbname": u.path.lstrip("/"),
        }
    if dbname:
        params["dbname"] = dbname
    return params


def connect(params: dict, application_name: str = APPLICATION_NAME) -> psycopg.Connection:
    return psycopg.connect(
        **params,
        autocommit=True,
        connect_timeout=10,
        application_name=application_name,
    )


def connect_env(conn_id: str, dbname: str | None = None,
                application_name: str = APPLICATION_NAME) -> psycopg.Connection:
    return connect(conn_params_from_env(conn_id, dbname), application_name)


def connect_airflow(conn_id: str, application_name: str = APPLICATION_NAME) -> psycopg.Connection:
    """Open a psycopg 3 connection from an Airflow connection id.

    The connection details come from Airflow, but the driver is chosen here, so the
    code does not depend on which driver PostgresHook happens to pick.
    """
    from airflow.sdk import BaseHook  # imported lazily: scripts and tests run without it

    c = BaseHook.get_connection(conn_id)
    return connect(
        {
            "host": c.host,
            "port": int(c.port or 5432),
            "user": c.login,
            "password": c.password,
            "dbname": c.schema,
        },
        application_name,
    )


def acquire_pipeline_lock(cur: psycopg.Cursor, wait: timedelta) -> None:
    """Take the pipeline advisory lock for the current transaction.

    Waits at most ``wait``; then raises LockBusyError so Airflow retries later. The
    lock is released automatically at COMMIT or ROLLBACK.
    """
    cur.execute("SELECT set_config('lock_timeout', %s, true)",
                (f"{int(wait.total_seconds() * 1000)}ms",))
    try:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (ADVISORY_LOCK_KEY,))
    except psycopg.errors.LockNotAvailable as exc:
        raise LockBusyError(
            f"another pipeline job held advisory lock {ADVISORY_LOCK_KEY} for more than {wait}"
        ) from exc
    cur.execute("SELECT set_config('lock_timeout', '0', true)")
