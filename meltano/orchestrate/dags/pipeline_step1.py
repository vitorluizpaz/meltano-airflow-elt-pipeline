"""Step 1 ELT DAG: extract CSV and PostgreSQL tables to date-partitioned CSV files."""

from airflow import DAG

from elt_tasks import DEFAULT_ARGS, START_DATE, build_step1_tasks

with DAG(
    "pipeline_step1",
    start_date=START_DATE,
    catchup=False,
    schedule="@daily",
    default_args=DEFAULT_ARGS,
) as dag:
    csv_task, postgres_tasks = build_step1_tasks()
    csv_task >> postgres_tasks
