-- Seeds public.articles with synthetic rows whose published_at runs from
-- 2016-01-01 up to about one hour before the seed runs.
--
-- Run as the application role (inside the postgres container):
--
--   docker compose exec postgres psql -U app_writer -d source_db \
--       -v rows=1000000 -f /sql/source/002_seed_articles.sql
--
-- `rows` defaults to 1,000,000. The script refuses to run on a non-empty table, so
-- it cannot double the data by accident.
--
-- Shape of the data:
--   * ids 1..rows, created_at increasing with id, evenly spread over the period
--   * published_at = created_at + 0..48 h; about 3 % are drafts (published_at NULL)
--   * about 30 % edited later: updated_at = publish time + 0..30 days
--   * about 2 % soft-deleted: deleted_at = updated_at + 0..60 days
--   * no timestamp is later than the end of the period, and updated_at >= created_at
-- The pseudo-random values come from a hash of the id, so every seed with the same
-- `rows` produces exactly the same data.

\set ON_ERROR_STOP on
\if :{?rows}
\else
  \set rows 1000000
\endif

SELECT count(*) = 0 AS articles_empty FROM public.articles \gset
\if :articles_empty
\else
  \echo 'public.articles is not empty: seed skipped.'
  \echo 'To reseed from scratch: TRUNCATE public.articles RESTART IDENTITY;'
  \quit
\endif

-- Deterministic number in [0, 1) for (id, salt).
CREATE FUNCTION pg_temp.u(g bigint, salt bigint) RETURNS double precision
    LANGUAGE sql IMMUTABLE
    AS $$ SELECT ((hashint8extended(g, salt) >> 11) & 9007199254740991)::double precision
                 / 9007199254740992 $$;

\echo 'Seeding' :rows 'articles ...'
\timing on

BEGIN;

INSERT INTO public.articles
    (id, title, content, published_at, author_id, created_at, updated_at, deleted_at)
SELECT
    s.id,
    'Seeded article #' || s.id,
    'Body of article ' || s.id || '. ' || repeat(md5(s.id::text), 10),
    s.published_at,
    1 + floor(pg_temp.u(s.id, 5) * 500)::bigint,
    s.created_at,
    s.updated_at,
    CASE WHEN pg_temp.u(s.id, 6) < 0.02
         THEN LEAST(s.updated_at + pg_temp.u(s.id, 7) * interval '60 days', s.t1)
    END
FROM (
    SELECT p.id, p.created_at, p.published_at, p.t1,
           CASE WHEN pg_temp.u(p.id, 3) < 0.30
                THEN LEAST(COALESCE(p.published_at, p.created_at)
                           + pg_temp.u(p.id, 4) * interval '30 days', p.t1)
                ELSE COALESCE(p.published_at, p.created_at)
           END AS updated_at
    FROM (
        SELECT c.id, c.created_at, c.t1,
               CASE WHEN pg_temp.u(c.id, 1) < 0.03 THEN NULL
                    ELSE LEAST(c.created_at + pg_temp.u(c.id, 2) * interval '48 hours', c.t1)
               END AS published_at
        FROM (
            SELECT g AS id,
                   b.t0 + (b.t1 - b.t0) * ((g - 1)::double precision / b.n) AS created_at,
                   b.t1
            FROM (
                SELECT timestamptz '2016-01-01 00:00:00+00'          AS t0,
                       date_trunc('minute', now()) - interval '1 hour' AS t1,
                       (:rows)::bigint                                AS n
            ) AS b,
            generate_series(1::bigint, (:rows)::bigint) AS g
        ) AS c
    ) AS p
) AS s
ORDER BY s.id;

-- Explicit ids were inserted, so move the identity sequence past them.
SELECT setval(pg_get_serial_sequence('public.articles', 'id'),
              (SELECT max(id) FROM public.articles));

COMMIT;

\timing off
ANALYZE public.articles;

-- Summary: total rows, drafts, soft-deleted, and the published_at range.
SELECT count(*)                                  AS total_rows,
       count(*) FILTER (WHERE published_at IS NULL) AS drafts,
       count(*) FILTER (WHERE deleted_at IS NOT NULL) AS soft_deleted,
       min(published_at)                         AS first_published_at,
       max(published_at)                         AS last_published_at
FROM public.articles;
