"""Load: CSV file -> staging.articles, tagged with the run id.

One transaction:
  1. COPY the file into a temporary table;
  2. delete rows staged earlier for this run id that are not in the file any more
     (a retried extract may return a different set);
  3. upsert into staging on (run_id, id), keeping only the newest version of an id
     if the file contains it more than once (ROW_NUMBER).

Running it again for the same run id and file gives the same staging content.
"""

from __future__ import annotations

import logging
from pathlib import Path

import psycopg
from psycopg import sql

from articles_pipeline.config import SOURCE_COLUMNS

log = logging.getLogger(__name__)

_COLS = sql.SQL(", ").join(sql.Identifier(c) for c in SOURCE_COLUMNS)
_SET_COLS = sql.SQL(", ").join(
    sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in SOURCE_COLUMNS if c != "id"
)

_CREATE_TMP = """
CREATE TEMP TABLE _load_articles (
    id           BIGINT,
    title        TEXT,
    content      TEXT,
    published_at TIMESTAMPTZ,
    author_id    BIGINT,
    created_at   TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ,
    deleted_at   TIMESTAMPTZ
) ON COMMIT DROP
"""

_PRUNE = """
DELETE FROM staging.articles AS s
WHERE s.run_id = %(run_id)s
  AND NOT EXISTS (SELECT 1 FROM _load_articles AS l WHERE l.id = s.id)
"""

_UPSERT = sql.SQL("""
INSERT INTO staging.articles (run_id, {cols})
SELECT %(run_id)s, {cols}
FROM (
    SELECT l.*,
           ROW_NUMBER() OVER (PARTITION BY l.id ORDER BY l.updated_at DESC NULLS LAST) AS rn
    FROM _load_articles AS l
) AS d
WHERE d.rn = 1
ON CONFLICT (run_id, id) DO UPDATE SET
    {set_cols},
    _staged_at = now(),
    merged_at  = NULL
""").format(cols=_COLS, set_cols=_SET_COLS)


def load_csv_to_staging(warehouse: psycopg.Connection, *, run_id: str, csv_path: str | Path) -> dict:
    copy_sql = sql.SQL(
        "COPY _load_articles ({cols}) FROM STDIN WITH (FORMAT csv, HEADER true)"
    ).format(cols=_COLS)

    with warehouse.transaction(), warehouse.cursor() as cur:
        cur.execute(_CREATE_TMP)
        with open(csv_path, "rb") as f, cur.copy(copy_sql) as copy:
            while data := f.read(1 << 20):
                copy.write(data)
        rows_in_file = cur.execute("SELECT count(*) FROM _load_articles").fetchone()[0]
        cur.execute(_PRUNE, {"run_id": run_id})
        pruned = cur.rowcount
        cur.execute(_UPSERT, {"run_id": run_id})
        rows_staged = cur.execute(
            "SELECT count(*) FROM staging.articles WHERE run_id = %s", (run_id,)
        ).fetchone()[0]

    result = {
        "rows_in_file": rows_in_file,
        "rows_staged": rows_staged,
        "duplicates_dropped": rows_in_file - rows_staged,
        "stale_rows_pruned": pruned,
    }
    log.info("load %s: %s", run_id, result)
    return result
