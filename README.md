# kumparan articles pipeline

An hourly ETL that copies the `articles` table from a PostgreSQL source database to a
PostgreSQL data warehouse, orchestrated by Apache Airflow. It covers:

- incremental loads (inserts, updates, soft deletes), every hour;
- a historical backfill from 2016 (bonus 1);
- hard-delete synchronisation (bonus 2);
- idempotent reruns: running a window again creates no duplicates.

## Architecture

```
source_db.public.articles
   │  extract: updated_at > wm_updated − 15 min  OR  deleted_at > wm_deleted − 15 min
   │           (one REPEATABLE READ snapshot, read-only role etl_reader)
   ▼
CSV file in ./data/articles/
   │  load: COPY → staging.articles (tagged with run_id, upsert on (run_id, id))
   ▼
staging.articles ── validate (critical checks) ──▶ merge, ONE transaction under an advisory lock:
                                                    • guarded upsert into dwh.dim_articles
                                                    • watermark = GREATEST(current, batch max)
                                                    • etl.run_log row
```

| DAG | Schedule | What it does |
|---|---|---|
| `articles_hourly` | `@hourly` | Incremental load: extract → load_staging → validate_staging → merge → data_quality. With params `start_time`/`end_time` it reruns a fixed window without touching the watermark. |
| `articles_backfill` | manual | Loads 2016 → now in id-range chunks of 50,000 (one transaction per chunk, resumable), then initialises the watermark to the time the backfill started. |
| `articles_reconcile_daily` | `@daily` (00:00 UTC) | Compares ids + delete status between source and warehouse with hash buckets; flags hard deletes, reloads missing rows, fixes delete-status drift. Then deletes merged staging rows and CSV files older than 7 days. |

Warehouse objects (`sql/warehouse/001_schema.sql`):

| Object | Purpose |
|---|---|
| `dwh.dim_articles` | Target. The 8 source columns + `is_deleted` (generated: soft or hard deleted), `hard_deleted_detected_at`, audit columns `_first_loaded_at`, `_last_loaded_at`, `_etl_run_id`. `PRIMARY KEY (id)`. |
| `staging.articles` | Every extracted batch with its `run_id`; `UNIQUE (run_id, id)`. |
| `etl.watermark` | `wm_updated`, `wm_deleted`. |
| `etl.run_log` | One row per merge / reconcile / failure, with row counts and source vs warehouse counts. |
| `etl.backfill_run`, `etl.backfill_progress` | Backfill plan and per-chunk progress. |

## Project layout

```
dags/                      the three DAG files (wiring only)
src/articles_pipeline/     extract, load, merge, quality, backfill, reconcile, cleanup
                           (plain Python + SQL, testable without the scheduler)
sql/source/                001_articles.sql (table), 002_seed_articles.sql (1M-row seed)
sql/warehouse/             001_schema.sql
scripts/                   simulate_changes.py (plays the application), evidence_report.py
tests/                     unit/, dags/ (DagBag), integration/ (real SQL on *_test_db)
docker/postgres/initdb/    first-start script: databases, roles, privileges, tables
data/  logs/  evidence/    CSV files, Airflow task logs, saved evidence reports
```

## Run it locally

Requirements: Docker Desktop (on Windows with the WSL 2 backend) with Compose v2, and
at least 6 GB of memory for Docker. All commands run from the project folder.

### 1. Configure

```bash
cp .env.example .env
```

Edit `.env` and replace every `change_me...` value. Use letters and digits only in
passwords. For `AIRFLOW_JWT_SECRET`, any long random string works, for example the
output of `python -c "import secrets; print(secrets.token_urlsafe(32))"`.

### 2. Start the stack

```bash
docker compose build
docker compose up -d
docker compose ps
```

Wait until `postgres`, `airflow-apiserver`, `airflow-scheduler` and
`airflow-dag-processor` are `healthy` and `airflow-init` has exited with code 0
(1–3 minutes on the first start).

> If a `postgres-data` volume already exists from an earlier version of this project,
> the init script does not run again and the tables are missing. Start clean with
> `docker compose down -v` and then `docker compose up -d`.

The Airflow UI is at <http://localhost:8080> (user `AIRFLOW_ADMIN_USERNAME`, password
`AIRFLOW_ADMIN_PASSWORD`). All DAGs start paused.

### 3. Run the tests

```bash
docker compose run --rm airflow-cli python -m pytest tests
```

Unit tests, DAG integrity tests and integration tests (on `source_test_db` /
`warehouse_test_db`, never on the real databases). Expected: all passed.

### 4. Seed 1,000,000 articles (2016 → today)

```bash
docker compose exec postgres psql -U app_writer -d source_db -v rows=1000000 -f /sql/source/002_seed_articles.sql
```

It prints the row count and the `published_at` range. Running it twice does nothing
(the script refuses a non-empty table).

### 5. Backfill

Keep `articles_hourly` paused. Unpause and trigger the backfill (UI: toggle
`articles_backfill`, then ▶ Trigger), or from the command line:

```bash
docker compose exec airflow-scheduler airflow dags unpause articles_backfill
docker compose exec airflow-scheduler airflow dags trigger articles_backfill
```

When the run is green:

```bash
docker compose run --rm airflow-cli python /opt/airflow/scripts/evidence_report.py --save after_backfill
```

Source and warehouse counts must match, with 0 duplicate ids. The report is saved in
`./evidence/`.

### 6. Hourly runs, with changes in between

```bash
docker compose exec airflow-scheduler airflow dags unpause articles_hourly
```

The first scheduled run starts within a minute or so (for the hour that just
started), then one at every full hour (times are UTC).

After the first hourly run is green, simulate the application:

```bash
docker compose run --rm airflow-cli python /opt/airflow/scripts/simulate_changes.py demo
```

It updates one article, soft-deletes one (sets `deleted_at` only, `updated_at`
unchanged, as the application does), hard-deletes one and inserts three, and prints
the ids. Write them down.

After the next hourly run:

```bash
docker compose run --rm airflow-cli python /opt/airflow/scripts/simulate_changes.py show --id <updated> --id <soft_deleted> --id <hard_deleted>
docker compose run --rm airflow-cli python /opt/airflow/scripts/evidence_report.py --id <updated> --id <soft_deleted> --save after_run_2
```

The updated and the soft-deleted article are already correct in the warehouse. The
hard-deleted article is still there with `is_deleted = FALSE`: a deleted row cannot be
seen by an incremental extract. It is flagged by the reconcile:

```bash
docker compose exec airflow-scheduler airflow dags unpause articles_reconcile_daily
docker compose exec airflow-scheduler airflow dags trigger articles_reconcile_daily
docker compose run --rm airflow-cli python /opt/airflow/scripts/simulate_changes.py show --id <hard_deleted>
```

Now it has `hard_deleted_detected_at` set and `is_deleted = TRUE`.

Each hourly run writes a `RUN SUMMARY` line in the log of its `data_quality` task
(extracted / inserted / updated / unchanged / soft-deleted, source vs warehouse
counts, watermark), and a row in `etl.run_log`.

### 7. Rerun an already-loaded window (idempotency)

Trigger `articles_hourly` with a window that was already loaded, e.g. the hour of the
second run (UI: Trigger with config, or):

```bash
docker compose exec airflow-scheduler airflow dags trigger articles_hourly \
  --conf '{"start_time": "2026-11-29T05:00:00+00:00", "end_time": "2026-11-29T06:00:00+00:00"}'
```

The `RUN SUMMARY` shows `mode=manual`, `inserted=0 updated=0 unchanged=N`, and the
watermark is not changed. `evidence_report.py` shows 0 duplicate ids.

Clearing a finished hourly run in the UI and running it again also works: it keeps the
same `run_id` and adds a second `etl.run_log` row. If the source has not changed in the
meantime, that row shows 0 inserted / 0 updated.

### Useful commands

```bash
# psql into the databases
docker compose exec postgres psql -U etl_writer -d warehouse_db
docker compose exec postgres psql -U app_writer -d source_db

# last pipeline runs
docker compose exec postgres psql -U etl_writer -d warehouse_db -c \
  "SELECT log_id, job, mode, status, rows_extracted, rows_inserted, rows_updated, rows_unchanged, source_total, warehouse_total FROM etl.run_log ORDER BY log_id DESC LIMIT 10"

# stop (data kept) / reset everything
docker compose down
docker compose down -v
```

## Design notes

- **Two watermarks with a 15-minute lookback.** `updated_at` catches inserts and
  updates; `deleted_at` catches soft deletes, which do not change `updated_at`. The
  lookback re-reads the last 15 minutes so rows whose transaction committed late are
  not missed. Rows re-read this way are counted as `unchanged`.
- **Guarded upsert.** A row is only updated when the incoming `updated_at` is not older
  and a business column differs. Audit columns are ignored, so reruns report 0 updates
  and an older copy never overwrites a newer one.
- **Watermark in the same transaction as the merge.** If the merge fails, the
  watermark does not move. Manual reruns never move it.
- **Hard deletes.** Detected by the daily reconcile (hash buckets of 100k → 1k ids →
  row by row) and kept as rows with `is_deleted = TRUE` and `hard_deleted_detected_at`.
  Differences that the next hourly run will pick up anyway are left alone.
- **One advisory lock** serialises every writer (hourly merge, backfill chunk,
  reconcile), on top of `max_active_runs=1`.
- **Retries.** 3 retries with exponential backoff (about 1, 2, 4 minutes) for
  transient errors. Bad parameters, a missing watermark and failed critical
  data-quality checks fail at once (no retries).

Known limits of this local proof of concept: an update that commits more than 15
minutes after its `updated_at` is missed until the row changes again (a production
setup would use CDC, e.g. Debezium); source, warehouse and Airflow metadata share one
PostgreSQL instance.

_Design decisions and their reasoning: to be written (docs/)._

## Tools and versions

| Component | Version |
|---|---|
| Apache Airflow | 3.3.2 (official image, LocalExecutor) |
| PostgreSQL | 18 (official image) |
| Python (in the Airflow image) | _fill in from evidence_report.py_ |
| Docker / Compose | _fill in: `docker version`, `docker compose version`_ |
| Machine | AMD Ryzen 7 5800H, 16 GB RAM, 1 TB SSD, _OS_ |

## AI Usage

_To be written (docs/ai-usage.md)._
