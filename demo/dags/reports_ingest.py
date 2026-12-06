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

dag.doc_md = """
# Ingest vendor reports

Pulls the daily vendor report and loads it into the **reports** schema.
Owned by the *data platform* team.

## Steps

1. `extract` downloads the report from the vendor's SFTP site.
2. `load_rows` inserts the rows into `reports.vendor_daily`.

## When it fails

- A duplicate key in `load_rows` means the vendor sent a row twice.
  Clear `load_rows` after the vendor fixes the file.
- Anything else: check the [runbook](https://example.com/runbooks/reports-ingest).

| Field | Value |
|---|---|
| Runs | 06:00 UTC |
| Takes | about 10 seconds |
"""

dag.get_task("load_rows").doc_md = """
Inserts the extracted rows into `reports.vendor_daily`.

The table has a unique key on `id`, so a repeated row fails the task:

```sql
INSERT INTO reports.vendor_daily (id) VALUES (1);
```
"""
