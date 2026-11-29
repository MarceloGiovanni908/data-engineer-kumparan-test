"""Extract, load and merge logic for the articles pipeline.

Kept outside ./dags so it can be unit-tested without running the Airflow
scheduler. The DAG files only wire these functions into tasks.
"""
