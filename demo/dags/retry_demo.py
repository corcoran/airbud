from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import START, work


def fetch(ti):
    work(2)
    if ti.try_number < 3:
        raise ConnectionError(f"price API timed out (try {ti.try_number} of 3)")


def publish():
    work(1)
    raise ValueError("publish target rejected the batch: 3 rows missing site_id")


# fetch succeeds on its third try; publish fails both of its tries, so every run ends failed.
with DAG(
    "retry_demo",
    schedule="*/20 * * * *",
    start_date=START,
    catchup=False,
    tags=["retries"],
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
) as dag:
    PythonOperator(task_id="fetch", python_callable=fetch) >> PythonOperator(
        task_id="publish", python_callable=publish, retries=1
    )
