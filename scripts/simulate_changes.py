"""Plays the article application between two hourly runs.

Runs inside the airflow-cli container and writes to source_db as app_writer
(connection AIRFLOW_CONN_SOURCE_APP_DB, defined only for airflow-cli):

    docker compose run --rm airflow-cli python /opt/airflow/scripts/simulate_changes.py demo
    docker compose run --rm airflow-cli python /opt/airflow/scripts/simulate_changes.py update --id 123
    docker compose run --rm airflow-cli python /opt/airflow/scripts/simulate_changes.py show --id 123 --id 456

Commands
    insert       --count N   new articles (published now)
    update       --id X      edit the title, updated_at = now()
    soft-delete  --id X      deleted_at = now(); updated_at NOT changed (as the app does)
    restore      --id X      deleted_at = NULL, updated_at = now()
    hard-delete  --id X      DELETE the row (only the daily reconcile can see this)
    demo                     1 update + 1 soft delete + 1 hard delete + 3 inserts,
                             on random existing ids; prints the ids to note down
    show         --id X ...  the row in the source and in the warehouse

Without --id, update / soft-delete / hard-delete pick a random active article.
Every command prints the source row before and after, with UTC timestamps.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

sys.path.insert(0, "/opt/airflow/src")  # also works when PYTHONPATH is not set

from articles_pipeline.config import SOURCE_APP_CONN_ID, WAREHOUSE_CONN_ID  # noqa: E402
from articles_pipeline.db import connect_env  # noqa: E402

SOURCE_COLS = "id, title, published_at, author_id, created_at, updated_at, deleted_at"
WAREHOUSE_COLS = ("id, title, published_at, updated_at, deleted_at, is_deleted, "
                  "hard_deleted_detected_at, _last_loaded_at, _etl_run_id")


def fmt(v) -> str:
    if isinstance(v, datetime):
        return v.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + "Z"
    return "NULL" if v is None else str(v)


def print_row(label: str, cols: str, row) -> None:
    if row is None:
        print(f"  {label}: (no row)")
        return
    names = [c.strip() for c in cols.split(",")]
    print(f"  {label}:")
    for n, v in zip(names, row):
        print(f"      {n:<26} {fmt(v)}")


def source_row(conn, article_id: int):
    return conn.execute(f"SELECT {SOURCE_COLS} FROM public.articles WHERE id = %s", (article_id,)).fetchone()


def warehouse_row(article_id: int):
    try:
        with connect_env(WAREHOUSE_CONN_ID) as wh:
            return wh.execute(
                f"SELECT {WAREHOUSE_COLS} FROM dwh.dim_articles WHERE id = %s", (article_id,)
            ).fetchone()
    except Exception as exc:  # noqa: BLE001 - show, but do not fail the simulator
        print(f"  (warehouse not readable: {exc})")
        return None


def pick_random_active(conn) -> int:
    row = conn.execute(
        "SELECT id FROM public.articles TABLESAMPLE SYSTEM (1) WHERE deleted_at IS NULL "
        "ORDER BY random() LIMIT 1"
    ).fetchone() or conn.execute(
        "SELECT id FROM public.articles WHERE deleted_at IS NULL ORDER BY random() LIMIT 1"
    ).fetchone()
    if row is None:
        sys.exit("no active article in the source")
    return row[0]


def change(conn, action: str, article_id: int | None) -> int:
    article_id = article_id or pick_random_active(conn)
    before = source_row(conn, article_id)
    if before is None:
        sys.exit(f"article {article_id} does not exist in the source")
    statements = {
        "update": ("UPDATE public.articles SET title = title || ' (edited ' || "
                   "to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') || ' UTC)', "
                   "updated_at = now() WHERE id = %s"),
        "soft-delete": "UPDATE public.articles SET deleted_at = now() WHERE id = %s",
        "restore": "UPDATE public.articles SET deleted_at = NULL, updated_at = now() WHERE id = %s",
        "hard-delete": "DELETE FROM public.articles WHERE id = %s",
    }
    with conn.transaction():
        conn.execute(statements[action], (article_id,))
    print(f"\n== {action} article {article_id} at {fmt(datetime.now(timezone.utc))}")
    print_row("source before", SOURCE_COLS, before)
    print_row("source after ", SOURCE_COLS, source_row(conn, article_id))
    return article_id


def insert(conn, count: int) -> list[int]:
    with conn.transaction():
        rows = conn.execute(
            """
            INSERT INTO public.articles (title, content, published_at, author_id)
            SELECT 'Simulated article ' || to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') || ' #' || g,
                   'Body written by simulate_changes.py. ' || md5(random()::text),
                   now(),
                   1 + floor(random() * 500)::bigint
            FROM generate_series(1, %s) AS g
            RETURNING id
            """,
            (count,),
        ).fetchall()
    ids = [r[0] for r in rows]
    print(f"\n== inserted {count} articles at {fmt(datetime.now(timezone.utc))}: ids {ids}")
    return ids


def show(conn, ids: list[int]) -> None:
    for article_id in ids:
        print(f"\n== article {article_id}")
        print_row("source   ", SOURCE_COLS, source_row(conn, article_id))
        print_row("warehouse", WAREHOUSE_COLS, warehouse_row(article_id))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command",
                        choices=["insert", "update", "soft-delete", "restore", "hard-delete", "demo", "show"])
    parser.add_argument("--id", type=int, action="append", dest="ids", help="article id (repeatable for show)")
    parser.add_argument("--count", type=int, default=3, help="rows for insert (default 3)")
    args = parser.parse_args()

    with connect_env(SOURCE_APP_CONN_ID, application_name="simulate_changes") as conn:
        if args.command == "insert":
            insert(conn, args.count)
        elif args.command == "show":
            if not args.ids:
                sys.exit("show needs at least one --id")
            show(conn, args.ids)
        elif args.command == "demo":
            updated = change(conn, "update", None)
            soft = change(conn, "soft-delete", None)
            hard = change(conn, "hard-delete", None)
            new = insert(conn, args.count)
            print("\n== note these ids for the evidence:")
            print(f"   updated={updated} soft_deleted={soft} hard_deleted={hard} inserted={new}")
            print("   after the next hourly run:   simulate_changes.py show "
                  f"--id {updated} --id {soft} --id {hard}")
        else:
            article_id = args.ids[0] if args.ids else None
            change(conn, args.command, article_id)


if __name__ == "__main__":
    main()
