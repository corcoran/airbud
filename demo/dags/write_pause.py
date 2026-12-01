from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import START, work

with DAG("write_pause", schedule=None, start_date=START, catchup=False, is_paused_upon_creation=False) as dag:
    PythonOperator(task_id="run", python_callable=lambda: work(1))
