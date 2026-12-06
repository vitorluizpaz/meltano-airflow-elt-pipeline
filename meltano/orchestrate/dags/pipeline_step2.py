"""Step 2 ELT DAG: load extracted CSV files into target PostgreSQL."""

from airflow import DAG

from elt_tasks import DEFAULT_ARGS, START_DATE, build_step2_task

with DAG(
    "pipeline_step2",
    start_date=START_DATE,
    catchup=False,
    schedule="@daily",
    default_args=DEFAULT_ARGS,
) as dag:
    build_step2_task()
