from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskMarker
from lib.common import START, work


def _load():
    raise ValueError("load always fails in the demo")


with DAG("write_mark", schedule=None, start_date=START, catchup=False, is_paused_upon_creation=False) as dag:
    extract = PythonOperator(task_id="extract", python_callable=lambda: work(1))
    load = PythonOperator(task_id="load", python_callable=_load)
    publish = PythonOperator(task_id="publish", python_callable=lambda: work(1))
    notify = PythonOperator(task_id="notify", python_callable=lambda: work(1))
    link = ExternalTaskMarker(
        task_id="link",
        external_dag_id="write_mark_linked",
        external_task_id="wait",
    )
    extract >> load >> [publish, link]
    publish >> notify
