from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import START, work


def extract():
    work(2)


def load_rows():
    from lib.db_helpers import insert_rows

    insert_rows([{"id": 1}, {"id": 1}])


with DAG(
    "reports_ingest",
    dag_display_name="Ingest vendor reports",
    schedule="0 6 * * *",
    start_date=START,
    catchup=False,
    tags=["reports", "DEMO-101"],
) as dag:
    PythonOperator(task_id="extract", python_callable=extract) >> PythonOperator(
        task_id="load_rows", python_callable=load_rows
    )
