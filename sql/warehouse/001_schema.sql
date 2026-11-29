-- Warehouse schema. Applied to warehouse_db and warehouse_test_db as role etl_writer
-- (the owner of both databases). Idempotent: safe to run more than once.
--
--   dwh.dim_articles      target table, one row per article id
--   staging.articles      every extracted batch, tagged with the run that loaded it
--   etl.watermark         incremental high-water marks (updated_at, deleted_at)
--   etl.run_log           one row per merge / reconcile execution, plus failures
--   etl.backfill_run      one row per backfill
--   etl.backfill_progress one row per id-range chunk of a backfill

CREATE SCHEMA IF NOT EXISTS dwh;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS etl;

-- ---------------------------------------------------------------------------------
-- Target
-- ---------------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dwh.dim_articles (
    -- the eight source columns
    id                       BIGINT      PRIMARY KEY,
    title                    TEXT        NOT NULL,
    content                  TEXT        NOT NULL,
    published_at             TIMESTAMPTZ,
    author_id                BIGINT      NOT NULL,
    created_at               TIMESTAMPTZ NOT NULL,
    updated_at               TIMESTAMPTZ NOT NULL,
    deleted_at               TIMESTAMPTZ,
    -- set by the daily reconcile when the id no longer exists in the source
    hard_deleted_detected_at TIMESTAMPTZ,
    -- TRUE for a soft delete (deleted_at copied from the source) and for a detected
    -- hard delete. Generated, so it can never disagree with the two columns above.
    is_deleted               BOOLEAN     GENERATED ALWAYS AS
                                 (deleted_at IS NOT NULL OR hard_deleted_detected_at IS NOT NULL) STORED,
    -- audit columns, never compared when deciding whether a row changed
    _first_loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    _last_loaded_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    _etl_run_id              TEXT        NOT NULL
);

CREATE INDEX IF NOT EXISTS dim_articles_updated_at_idx   ON dwh.dim_articles (updated_at);
CREATE INDEX IF NOT EXISTS dim_articles_published_at_idx ON dwh.dim_articles (published_at);

-- ---------------------------------------------------------------------------------
-- Staging
-- ---------------------------------------------------------------------------------
-- Permanent table. Every batch keeps its run_id, so a failed run can be inspected
-- and re-merged. Columns are nullable on purpose: a bad source row still lands here
-- and is rejected by the data-quality check with a clear message, instead of
-- failing inside COPY. Merged rows are deleted after 7 days by the daily DAG.
CREATE TABLE IF NOT EXISTS staging.articles (
    run_id       TEXT        NOT NULL,
    id           BIGINT,
    title        TEXT,
    content      TEXT,
    published_at TIMESTAMPTZ,
    author_id    BIGINT,
    created_at   TIMESTAMPTZ,
    updated_at   TIMESTAMPTZ,
    deleted_at   TIMESTAMPTZ,
    _staged_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    merged_at    TIMESTAMPTZ,
    CONSTRAINT staging_articles_run_id_id_key UNIQUE (run_id, id)
);

CREATE INDEX IF NOT EXISTS staging_articles_merged_at_idx ON staging.articles (merged_at);

-- ---------------------------------------------------------------------------------
-- Control tables
-- ---------------------------------------------------------------------------------
-- Written in the same transaction as the merge. Scheduled runs only move it forward
-- (GREATEST); manual reruns never touch it; the backfill creates it.
CREATE TABLE IF NOT EXISTS etl.watermark (
    pipeline          TEXT        PRIMARY KEY,
    wm_updated        TIMESTAMPTZ NOT NULL,
    wm_deleted        TIMESTAMPTZ NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_by_run_id TEXT
);

-- Append-only: a rerun of the same Airflow run adds a second row, which is how the
-- idempotency evidence shows "0 inserted, 0 updated" for the rerun.
CREATE TABLE IF NOT EXISTS etl.run_log (
    log_id             BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id             TEXT        NOT NULL,
    job                TEXT        NOT NULL,   -- hourly | backfill | reconcile
    mode               TEXT,                   -- scheduled | manual | backfill | reconcile
    status             TEXT        NOT NULL,   -- merged | success | success_with_warnings | failed
    window_start       TIMESTAMPTZ,
    window_end         TIMESTAMPTZ,
    wm_updated_before  TIMESTAMPTZ,
    wm_deleted_before  TIMESTAMPTZ,
    wm_updated_after   TIMESTAMPTZ,
    wm_deleted_after   TIMESTAMPTZ,
    rows_extracted     BIGINT,
    rows_inserted      BIGINT,
    rows_updated       BIGINT,
    rows_unchanged     BIGINT,
    rows_soft_deleted  BIGINT,
    rows_restored      BIGINT,
    rows_hard_deleted  BIGINT,
    rows_reloaded      BIGINT,
    source_total       BIGINT,
    source_active      BIGINT,
    warehouse_total    BIGINT,                 -- rows not flagged as hard-deleted
    warehouse_active   BIGINT,                 -- rows with is_deleted = FALSE
    message            TEXT,
    details            JSONB       NOT NULL DEFAULT '{}'::jsonb,
    started_at         TIMESTAMPTZ,
    finished_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS run_log_run_id_idx ON etl.run_log (run_id);

CREATE TABLE IF NOT EXISTS etl.backfill_run (
    backfill_id       TEXT        PRIMARY KEY,
    source_started_at TIMESTAMPTZ NOT NULL,    -- source clock when the backfill started
    id_min            BIGINT,
    id_max            BIGINT,
    source_rows       BIGINT      NOT NULL,
    chunk_size        INTEGER     NOT NULL,
    status            TEXT        NOT NULL DEFAULT 'running',   -- running | done
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS etl.backfill_progress (
    backfill_id  TEXT        NOT NULL REFERENCES etl.backfill_run (backfill_id),
    chunk_no     INTEGER     NOT NULL,
    id_from      BIGINT      NOT NULL,
    id_to        BIGINT      NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'pending',   -- pending | done
    rows_loaded  BIGINT,
    finished_at  TIMESTAMPTZ,
    PRIMARY KEY (backfill_id, chunk_no)
);
