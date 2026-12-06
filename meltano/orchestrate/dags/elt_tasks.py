"""Shared configuration and task builders for the Meltano ELT DAGs."""

from datetime import datetime, timedelta
import os

from airflow.operators.bash import BashOperator  # type: ignore

MELTANO_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

START_DATE = datetime(2024, 1, 1)

# Empty Northwind tables (customer_customer_demo, customer_demographics) are
# intentionally omitted because tap-postgres errors on empty tables.
EXTRACTOR_NAMES = [
    "us_states",
    "orders",
    "products",
    "suppliers",
    "customers",
    "categories",
    "employees",
    "territories",
    "employee_territories",
    "shippers",
    "region",
]


def _task_env() -> dict[str, str]:
    local_bin = os.path.join(os.path.expanduser("~"), ".local", "bin")
    current_path = os.environ.get("PATH", "")
    return {
        "EXECUTION_DATE": "{{ ds }}",
        "PATH": f"{local_bin}:{current_path}" if current_path else local_bin,
    }


def build_step1_tasks() -> tuple[BashOperator, list[BashOperator]]:
    """Build Step 1 tasks: extract CSV and PostgreSQL tables to local CSVs."""
    env = _task_env()
    csv_task = BashOperator(
        task_id="tap-csv_target-csv",
        bash_command="meltano run tap-csv target-csv",
        cwd=MELTANO_DIR,
        env=env,
        append_env=True,
    )
    postgres_tasks = [
        BashOperator(
            task_id=f"tap_postgres_target_db_csv_{extractor}",
            bash_command=(
                'export TABLE={{ params["table"] }} && '
                'meltano run tap-postgres-{{ params["extractor_name"] }} target-db-csv'
            ),
            cwd=MELTANO_DIR,
            env=env,
            append_env=True,
            params={
                "extractor_name": extractor,
                "table": f"public-{extractor}",
            },
        )
        for extractor in EXTRACTOR_NAMES
    ]
    return csv_task, postgres_tasks


def build_step2_task() -> BashOperator:
    """Build Step 2 task: load extracted CSV files into target PostgreSQL."""
    return BashOperator(
        task_id="tap-csv2_target-postgres",
        bash_command="meltano run tap-csv2 target-postgres",
        cwd=MELTANO_DIR,
        env=_task_env(),
        append_env=True,
    )
