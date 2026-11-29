"""Prints the numbers the submission needs, and optionally saves them to ./evidence.

    docker compose run --rm airflow-cli python /opt/airflow/scripts/evidence_report.py
    docker compose run --rm airflow-cli python /opt/airflow/scripts/evidence_report.py \
        --id 123 --id 456 --runs 10 --save after_run_2

Sections
    versions        Airflow, PostgreSQL, Python, OS of the container
    source          total / active / soft-deleted rows, published_at range and per year
    warehouse       total / active / soft-deleted / hard-deleted rows, duplicate ids
    comparison      source vs warehouse counts
    watermark       etl.watermark
    run log         the last N rows of etl.run_log
    articles        --id: the row in the source and in the warehouse

--save NAME writes the same text to /opt/airflow/evidence/<UTC timestamp>_NAME.txt
(./evidence on your machine).
"""

from __future__ import annotations

import argparse
import io
import platform
import sys
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, "/opt/airflow/src")

from articles_pipeline.config import SOURCE_CONN_ID, WAREHOUSE_CONN_ID  # noqa: E402
from articles_pipeline.db import connect_env  # noqa: E402

EVIDENCE_DIR = Path("/opt/airflow/evidence")


def fmt(v) -> str:
    if isinstance(v, datetime):
        return v.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + "Z"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    return "NULL" if v is None else str(v)


def table(headers: list[str], rows: list[tuple]) -> None:
    cells = [[fmt(v) for v in r] for r in rows]
    widths = [max([len(h)] + [len(r[i]) for r in cells]) for i, h in enumerate(headers)]
    print("  " + " | ".join(h.ljust(w) for h, w in zip(headers, widths)))
    print("  " + "-+-".join("-" * w for w in widths))
    for r in cells:
        print("  " + " | ".join(c.ljust(w) for c, w in zip(r, widths)))


def section(title: str) -> None:
    print(f"\n=== {title} " + "=" * max(0, 70 - len(title)))


def report(args) -> None:
    print(f"Evidence report generated at {fmt(datetime.now(timezone.utc))}")
    with connect_env(SOURCE_CONN_ID, application_name="evidence_report") as src, \
         connect_env(WAREHOUSE_CONN_ID, application_name="evidence_report") as wh:

        section("versions")
        try:
            import airflow
            airflow_version = airflow.__version__
        except Exception:  # noqa: BLE001
            airflow_version = "(not importable)"
        print(f"  Apache Airflow : {airflow_version}")
        print(f"  PostgreSQL     : {src.execute('SHOW server_version').fetchone()[0]}")
        print(f"  Python         : {platform.python_version()}")
        print(f"  Container OS   : {platform.platform()}")

        section("source_db.public.articles")
        s = src.execute(
            """
            SELECT count(*), count(*) FILTER (WHERE deleted_at IS NULL),
                   count(*) FILTER (WHERE deleted_at IS NOT NULL),
                   count(*) FILTER (WHERE published_at IS NULL),
                   min(published_at), max(published_at), max(updated_at), max(id)
            FROM public.articles
            """
        ).fetchone()
        table(["total", "active", "soft_deleted", "drafts", "min published_at",
               "max published_at", "max updated_at", "max id"], [s])
        print("\n  published_at per year:")
        table(["year", "articles"], src.execute(
            "SELECT extract(year FROM published_at AT TIME ZONE 'UTC')::int, count(*) "
            "FROM public.articles WHERE published_at IS NOT NULL GROUP BY 1 ORDER BY 1"
        ).fetchall())

        section("warehouse_db.dwh.dim_articles")
        w = wh.execute(
            """
            SELECT count(*),
                   count(*) FILTER (WHERE hard_deleted_detected_at IS NULL),
                   count(*) FILTER (WHERE NOT is_deleted),
                   count(*) FILTER (WHERE deleted_at IS NOT NULL),
                   count(*) FILTER (WHERE hard_deleted_detected_at IS NOT NULL),
                   count(*) - count(DISTINCT id),
                   max(updated_at)
            FROM dwh.dim_articles
            """
        ).fetchone()
        table(["rows", "present (not hard-deleted)", "active", "soft_deleted", "hard_deleted",
               "duplicate ids", "max updated_at"], [w])

        section("comparison (now)")
        table(["measure", "source", "warehouse", "difference"], [
            ("rows that exist in the source", s[0], w[1], w[1] - s[0]),
            ("active rows (not deleted)", s[1], w[2], w[2] - s[1]),
            ("soft-deleted rows", s[2], w[3], w[3] - s[2]),
        ])
        print("  Note: changes made after the last hourly run show up here until the next run.")

        section("etl.watermark")
        table(["pipeline", "wm_updated", "wm_deleted", "updated_at", "updated_by_run_id"],
              wh.execute("SELECT pipeline, wm_updated, wm_deleted, updated_at, updated_by_run_id "
                         "FROM etl.watermark").fetchall())

        section(f"etl.run_log (last {args.runs})")
        rows = wh.execute(
            """
            SELECT log_id, finished_at, job, mode, status, run_id,
                   rows_extracted, rows_inserted, rows_updated, rows_unchanged,
                   rows_soft_deleted, rows_restored, rows_hard_deleted, rows_reloaded,
                   source_total, warehouse_total, source_active, warehouse_active
            FROM etl.run_log ORDER BY log_id DESC LIMIT %s
            """,
            (args.runs,),
        ).fetchall()
        table(["log", "finished", "job", "mode", "status", "run_id", "extr", "ins", "upd", "unch",
               "soft_del", "restored", "hard_del", "reloaded", "src_total", "wh_total",
               "src_active", "wh_active"], list(reversed(rows)))
        messages = wh.execute(
            "SELECT log_id, message FROM etl.run_log WHERE message IS NOT NULL "
            "ORDER BY log_id DESC LIMIT %s", (args.runs,)
        ).fetchall()
        if messages:
            print("\n  messages:")
            for log_id, message in reversed(messages):
                print(f"   [{log_id}] {message}")

        for article_id in args.ids or []:
            section(f"article {article_id}")
            print("  source:")
            table(["id", "title", "updated_at", "deleted_at"], src.execute(
                "SELECT id, title, updated_at, deleted_at FROM public.articles WHERE id = %s",
                (article_id,)).fetchall() or [("(no row: hard-deleted or never existed)", "", "", "")])
            print("  warehouse:")
            table(["id", "title", "updated_at", "deleted_at", "is_deleted", "hard_deleted_detected_at",
                   "_last_loaded_at", "_etl_run_id"], wh.execute(
                "SELECT id, title, updated_at, deleted_at, is_deleted, hard_deleted_detected_at, "
                "_last_loaded_at, _etl_run_id FROM dwh.dim_articles WHERE id = %s",
                (article_id,)).fetchall() or [("(no row)",) + ("",) * 7])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--id", type=int, action="append", dest="ids", help="article id to show (repeatable)")
    parser.add_argument("--runs", type=int, default=8, help="run_log rows to show (default 8)")
    parser.add_argument("--save", metavar="NAME", help="also save to evidence/<timestamp>_NAME.txt")
    args = parser.parse_args()

    buffer = io.StringIO()
    with redirect_stdout(buffer):
        report(args)
    text = buffer.getvalue()
    print(text, end="")
    if args.save:
        EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = EVIDENCE_DIR / f"{stamp}_{args.save}.txt"
        path.write_text(text, encoding="utf-8")
        print(f"\nsaved to {path} (./evidence on the host)")


if __name__ == "__main__":
    main()
