import random
from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from lib.common import START, work


def flaky():
    work(2)
    if random.random() < 0.1:
        raise RuntimeError("upstream price feed returned no data")


def steady():
    work(2)


SIMPLE = [
    ("prices_every_2m", "*/2 * * * *", ["prices"], steady),
    ("prices_every_5m", "*/5 * * * *", ["Prices"], flaky),
    ("weather_hourly", "0 * * * *", ["weather"], steady),
    ("weather_projected", "5 * * * *", ["weather"], steady),
    ("weather_6h", "0 */6 * * *", ["weather"], steady),
    ("reports_transform", "0 6 * * *", ["reports"], steady),
    ("reports_publish", "15 6 * * *", ["REPORTS"], steady),
    ("digest_weekly", "0 17 * * SUN", ["digest"], steady),
    ("billing_monthly", "0 22 1 * *", ["billing", "DEMO-202"], steady),
    ("cleanup_daily", timedelta(days=1), ["ops"], steady),
]

for dag_id, schedule, tags, fn in SIMPLE:
    with DAG(dag_id, schedule=schedule, start_date=START, catchup=False, tags=tags) as dag:
        PythonOperator(task_id="run", python_callable=fn)
    globals()[dag_id] = dag
