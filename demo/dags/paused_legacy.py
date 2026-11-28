from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import START, work

with DAG(
    "paused_legacy", schedule="0 4 * * *", start_date=START, catchup=False, tags=["legacy"], is_paused_upon_creation=True
) as dag:
    PythonOperator(task_id="run", python_callable=lambda: work(2))
