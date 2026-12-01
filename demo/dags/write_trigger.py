from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from lib.common import START


def _run(**context):
    print(context["dag_run"].conf.get("extra_key"))


with DAG(
    "write_trigger",
    schedule=None,
    start_date=START,
    catchup=False,
    is_paused_upon_creation=False,
    params={"window_days": Param(7, type="integer", minimum=1, maximum=31), "region": "east"},
) as dag:
    PythonOperator(task_id="run", python_callable=_run)
