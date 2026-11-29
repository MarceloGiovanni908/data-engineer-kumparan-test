# Official Airflow image plus the few extra packages this project needs.
# psycopg2 and the Postgres provider already ship with apache/airflow.
ARG AIRFLOW_VERSION=3.3.2
FROM apache/airflow:${AIRFLOW_VERSION}

ARG AIRFLOW_VERSION
COPY requirements.txt /requirements.txt
# Re-stating apache-airflow==<version> stops pip from upgrading or downgrading
# Airflow while it installs the extra requirements (recommended by the Airflow docs).
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
