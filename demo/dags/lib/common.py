import time
from datetime import datetime, timedelta, timezone

START = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=30)


def work(seconds=3):
    time.sleep(seconds)


def reports_table():
    from airflow.models import Variable

    return Variable.get("reports_table", default_var="reports")
