"""Daily Airflow DAG: extract -> load -> dbt run -> dbt test.

Runs at 01:00 IST. Retries twice; a failed dbt test fails the run, so bad
data never silently reaches the dashboard.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"

default_args = {
    "owner": "you",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="air_quality_pipeline",
    description="Open-Meteo -> Postgres -> dbt -> Metabase",
    schedule="0 1 * * *",  # daily 01:00 (set Airflow timezone to Asia/Kolkata)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["data-engineering", "air-quality"],
) as dag:
    extract = BashOperator(
        task_id="extract",
        bash_command=f"cd {PROJECT_DIR} && python src/extract.py --days 2",
    )
    load = BashOperator(
        task_id="load",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            "python src/load.py data/raw/air_quality_$(date +%F).csv"
        ),
    )
    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_DIR}/dbt && dbt deps --profiles-dir . "
            "&& dbt run --profiles-dir ."
        ),
    )
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {PROJECT_DIR}/dbt && dbt test --profiles-dir .",
    )

    extract >> load >> dbt_run >> dbt_test
