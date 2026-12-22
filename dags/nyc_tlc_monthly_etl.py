from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator


default_args = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="nyc_tlc_monthly_etl",
    description="Monthly NYC TLC Medallion Pipeline (currently Milestone 1: Bronze Ingestion)",
    default_args=default_args,
    start_date=datetime(2022, 1, 1),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,  # Processes 1 month at a time to protect laptop RAM
    tags=["nyc-tlc", "bronze", "minio"],
) as dag:

    # Lets you pass {"year_month": "2025-01"} in Airflow UI, or defaults to the scheduled month
    target_month = "{{ dag_run.conf.get('year_month', ds[:7]) }}"

    ingest_bronze = BashOperator(
        task_id="ingest_tlc_to_minio_bronze",
        bash_command=(
            f"python -m src.ingestion.download_tlc --year-month {target_month}"
        ),
    )

    # Milestone 2 & 3 tasks will chain right after ingest_bronze:
    # ingest_bronze >> spark_bronze_to_silver >> spark_silver_to_gold >> load_postgres >> reconcile_marts
