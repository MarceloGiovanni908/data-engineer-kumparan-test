"""The local stack is wired the way the architecture says: roles, privileges,
databases, tables, PostgreSQL version and timezone.

Run inside the Airflow image, against the running postgres container:

    docker compose run --rm airflow-cli python -m pytest tests -m integration

It reads the same AIRFLOW_CONN_* environment variables the DAGs use.
"""

import psycopg
import psycopg.errors
import pytest

from articles_pipeline.db import conn_params_from_env

pytestmark = pytest.mark.integration


def conn_params(conn_id: str, dbname: str | None = None) -> dict:
    try:
        params = conn_params_from_env(conn_id, dbname)
    except KeyError as exc:
        pytest.skip(str(exc))
    return {**params, "connect_timeout": 5}


def query_one(params: dict, sql: str) -> tuple:
    with psycopg.connect(**params) as conn:
        return conn.execute(sql).fetchone()


def test_source_connection_uses_read_only_reader():
    row = query_one(
        conn_params("source_db"),
        "SELECT current_database(), current_user, current_setting('transaction_read_only')",
    )
    assert row == ("source_db", "etl_reader", "on")


def test_source_reader_cannot_write():
    with psycopg.connect(**conn_params("source_db")) as conn:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            conn.execute("CREATE TEMP TABLE must_fail (x int)")


def test_source_reader_can_read_articles():
    (n,) = query_one(conn_params("source_db"), "SELECT count(*) FROM public.articles")
    assert n >= 0


def test_warehouse_connection_uses_etl_writer():
    row = query_one(conn_params("warehouse_db"), "SELECT current_database(), current_user")
    assert row == ("warehouse_db", "etl_writer")


def test_warehouse_tables_exist_and_belong_to_etl_writer():
    with psycopg.connect(**conn_params("warehouse_db")) as conn:
        rows = conn.execute(
            """
            SELECT schemaname || '.' || tablename, tableowner
            FROM pg_tables WHERE schemaname IN ('dwh', 'staging', 'etl') ORDER BY 1
            """
        ).fetchall()
    assert dict(rows) == {
        "dwh.dim_articles": "etl_writer",
        "etl.backfill_progress": "etl_writer",
        "etl.backfill_run": "etl_writer",
        "etl.run_log": "etl_writer",
        "etl.watermark": "etl_writer",
        "staging.articles": "etl_writer",
    }


def test_app_role_owns_source_table():
    row = query_one(
        conn_params("source_app_db"),
        "SELECT current_user, tableowner FROM pg_tables WHERE schemaname = 'public' AND tablename = 'articles'",
    )
    assert row == ("app_writer", "app_writer")


@pytest.mark.parametrize(
    "conn_id, other_db",
    [
        ("source_db", "warehouse_db"),
        ("source_db", "airflow_db"),
        ("warehouse_db", "source_db"),
        ("warehouse_db", "airflow_db"),
    ],
)
def test_roles_cannot_reach_other_databases(conn_id, other_db):
    with pytest.raises(psycopg.OperationalError, match="permission denied"):
        psycopg.connect(**conn_params(conn_id, dbname=other_db)).close()


def test_server_is_postgres_18_in_utc():
    version_num, tz = query_one(
        conn_params("warehouse_db"),
        "SELECT current_setting('server_version_num')::int, current_setting('TimeZone')",
    )
    assert version_num >= 180000, f"expected PostgreSQL 18+, got {version_num}"
    assert tz == "UTC"
