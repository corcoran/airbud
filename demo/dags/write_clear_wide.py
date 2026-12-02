from airflow import DAG
from airflow.decorators import task
from lib.common import START, work

# The two failing tasks are leaves, so six tasks succeed in every run.
with DAG(
    "write_clear_wide",
    schedule=None,
    start_date=START,
    catchup=False,
    is_paused_upon_creation=False,
) as dag:

    @task
    def extract():
        work(1)

    @task
    def load_orders():
        work(1)

    @task
    def load_products():
        work(1)

    @task
    def load_customers():
        raise ValueError("load_customers always fails in the demo")

    @task
    def transform():
        work(1)

    @task
    def publish():
        work(1)

    @task
    def notify(channel):
        work(1)

    @task
    def report():
        raise ValueError("report always fails in the demo")

    orders, products = load_orders(), load_products()
    extract() >> [orders, products, load_customers()]
    step = transform()
    [orders, products] >> step
    sent = publish()
    step >> [sent, report()]
    sent >> notify.expand(channel=["email", "slack", "pager"])
