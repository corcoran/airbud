from airflow.decorators import dag, task
from lib.common import START, work


@dag(dag_id="mapped_fanout", schedule="0 3 * * *", start_date=START, catchup=False, tags=["fanout"])
def mapped_fanout():
    @task
    def process(item):
        work(1)
        if item == 7:
            raise ValueError(f"item {item} could not be processed")
        return item

    process.expand(item=list(range(1, 13)))


mapped_fanout()
