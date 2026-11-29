#!/usr/bin/env bash
# Runs ONCE, on the first start of the postgres container (empty data volume),
# as the `postgres` superuser. To run it again: docker compose down -v
#
# One database per responsibility, one role per database:
#   airflow_db         Airflow metadata             owner: airflow
#   source_db          OLTP source (`articles`)     owner: app_writer, read-only for etl_reader
#   warehouse_db       data warehouse               owner: etl_writer
#   source_test_db     same layout, integration tests only
#   warehouse_test_db  same layout, integration tests only
#
# Then it creates the tables (sql/source, sql/warehouse) as the owning roles, so table
# ownership and default privileges are right. The seed is NOT run here; it is a
# separate, explicit step (see README).
set -e

: "${AIRFLOW_DB_PASSWORD:?AIRFLOW_DB_PASSWORD is not set}"
: "${SOURCE_APP_PASSWORD:?SOURCE_APP_PASSWORD is not set}"
: "${SOURCE_ETL_PASSWORD:?SOURCE_ETL_PASSWORD is not set}"
: "${WAREHOUSE_ETL_PASSWORD:?WAREHOUSE_ETL_PASSWORD is not set}"

# Passwords are passed as psql variables and quoted by psql (:'var'), never pasted
# into the SQL text by the shell.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
  -v airflow_pw="$AIRFLOW_DB_PASSWORD" \
  -v app_pw="$SOURCE_APP_PASSWORD" \
  -v reader_pw="$SOURCE_ETL_PASSWORD" \
  -v writer_pw="$WAREHOUSE_ETL_PASSWORD" <<'EOSQL'
-- Login roles; none of them is a superuser.
CREATE ROLE airflow    LOGIN PASSWORD :'airflow_pw';
CREATE ROLE app_writer LOGIN PASSWORD :'app_pw';
CREATE ROLE etl_reader LOGIN PASSWORD :'reader_pw';
CREATE ROLE etl_writer LOGIN PASSWORD :'writer_pw';

-- Every session of the ETL reader is read-only, even if it is granted more by mistake.
ALTER ROLE etl_reader SET default_transaction_read_only = on;

CREATE DATABASE airflow_db        OWNER airflow;
CREATE DATABASE source_db         OWNER app_writer;
CREATE DATABASE warehouse_db      OWNER etl_writer;
CREATE DATABASE source_test_db    OWNER app_writer;
CREATE DATABASE warehouse_test_db OWNER etl_writer;

-- By default PUBLIC may connect to every database. Remove that so each role only
-- reaches its own database(s); owners keep their access.
REVOKE CONNECT ON DATABASE airflow_db, source_db, warehouse_db, source_test_db, warehouse_test_db FROM PUBLIC;
GRANT  CONNECT ON DATABASE source_db, source_test_db TO etl_reader;
EOSQL

# Read access for the ETL on every table app_writer creates later in the source databases.
for db in source_db source_test_db; do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" <<'EOSQL'
GRANT USAGE ON SCHEMA public TO etl_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE app_writer IN SCHEMA public GRANT SELECT ON TABLES TO etl_reader;
EOSQL
done

# Tables. SET ROLE makes the owning role the owner of every object created.
for db in source_db source_test_db; do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" <<'EOSQL'
SET ROLE app_writer;
\i /sql/source/001_articles.sql
EOSQL
done

for db in warehouse_db warehouse_test_db; do
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$db" <<'EOSQL'
SET ROLE etl_writer;
\i /sql/warehouse/001_schema.sql
EOSQL
done

echo "init: created airflow_db, source_db, warehouse_db, source_test_db, warehouse_test_db, roles and tables"
