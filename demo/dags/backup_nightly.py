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
