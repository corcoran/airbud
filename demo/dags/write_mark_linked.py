from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from lib.common import START, work

with DAG("write_mark_linked", schedule=None, start_date=START, catchup=False, is_paused_upon_creation=False) as dag:
    wait = ExternalTaskSensor(
        task_id="wait",
        external_dag_id="write_mark",
        external_task_id="link",
        mode="poke",
        poke_interval=5,
        timeout=600,
    )
    report = PythonOperator(task_id="report", python_callable=lambda: work(1))
    wait >> report
