import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import work

with DAG(
    "pacific_prices",
    schedule="30 13 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Los_Angeles"),
    catchup=False,
    tags=["prices"],
) as dag:
    PythonOperator(task_id="fetch", python_callable=work, op_args=[1])
