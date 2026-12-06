from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import START, work

with DAG(
    "backup_nightly",
    description="Snapshots the warehouse every night",
    schedule="15 6 * * *",
    start_date=START,
    catchup=False,
    tags=["backup"],
) as dag:
    PythonOperator(task_id="snapshot", python_callable=lambda: work(90))

dag.doc_md = """
# Nightly warehouse backup

Takes a snapshot of the warehouse at 06:15 UTC. A snapshot is kept for 30 days.

> Don't clear a running snapshot. Wait for it to finish first.
"""
