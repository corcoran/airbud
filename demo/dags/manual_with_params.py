from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from lib.common import START, work

with DAG(
    "manual_with_params",
    dag_display_name="Run by hand with params",
    schedule=None,
    start_date=START,
    catchup=False,
    tags=["ops"],
    params={
        "customer": Param("acme", type="string", pattern="^[a-z]+$", description="Lowercase customer code"),
        "batch_size": Param(100, type="integer", minimum=1, maximum=1000),
        "ratio": Param(0.5, type="number"),
        "dry_run": Param(True, type="boolean"),
        "mode": Param("fast", type="string", enum=["fast", "full", "audit"]),
    },
) as dag:
    PythonOperator(task_id="run", python_callable=lambda: work(2))

dag.doc_md = """
# Run by hand with params

Trigger it with `t` and fill in the form:

- **customer**: a lowercase customer code, such as `acme`
- **batch_size**: rows per batch, 1 to 1000
- **mode**: `fast`, `full` or `audit`
"""
