"""Full ELT DAG: extract CSV + PostgreSQL sources and load into target PostgreSQL."""

from airflow import DAG

from elt_tasks import DEFAULT_ARGS, START_DATE, build_step1_tasks, build_step2_task

with DAG(
    "pipeline_full",
    start_date=START_DATE,
    catchup=False,
    schedule="@daily",
    default_args=DEFAULT_ARGS,
) as dag:
    csv_task, postgres_tasks = build_step1_tasks()
    load_task = build_step2_task()
    csv_task >> postgres_tasks >> load_task
