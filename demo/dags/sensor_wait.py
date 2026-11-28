from datetime import timedelta

from airflow import DAG
from airflow.sensors.time_delta import TimeDeltaSensorAsync
from lib.common import START

with DAG("sensor_wait", schedule="30 * * * *", start_date=START, catchup=False, tags=["ops"]) as dag:
    TimeDeltaSensorAsync(task_id="wait", delta=timedelta(seconds=30))
