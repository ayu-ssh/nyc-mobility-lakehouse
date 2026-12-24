"""
Full Monthly NYC TLC Medallion Pipeline DAG (Bronze -> Silver -> 4 Gold Marts -> ANALYZE).

Order matters:
  1. ingest_tlc_to_minio_bronze : Discovers official TLC URLs & streams raw Parquet to MinIO
  2. check_all_4_bronze_files   : Short-circuits cleanly if TLC hasn't published all 4 files yet
  3. build_silver_delta         : Standardizes & quarantines bad rows into Delta Lake
  4. build_gold_market          : Runs FIRST (publishes gold.market_coverage release gate)
  5. build_gold_geo             : Monthly OD & borough/zone Gold mart
  6. build_gold_temporal        : Single-fact hourly Gold mart + refreshes mv_temporal_hourly_city
  7. build_gold_financial       : Exact-cent monthly financial + $0.50 bin Gold mart
  8. analyze_gold_schema        : Runs ANALYZE on gold.* tables & MV for fresh planner/reltuples stats

Runs strictly sequentially (1 Spark JVM at a time) to protect laptop RAM.
Manual trigger example in Airflow UI: {"year_month": "2026-01"}
"""

import os
from datetime import datetime, timedelta

import boto3
import psycopg2
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, ShortCircuitOperator


VEHICLES = ("yellow", "green", "fhv", "hvfhv")


def check_all_4_bronze_files(year_month: str) -> bool:
    """Return True only if all 4 TLC vehicle Parquet files exist in MinIO Bronze."""
    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )

    missing = []
    for vehicle in VEHICLES:
        prefix = f"bronze/trips/vehicle_type={vehicle}/year_month={year_month}/"
        resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        parquet_keys = [
            obj["Key"]
            for obj in resp.get("Contents", [])
            if obj["Key"].lower().endswith(".parquet") and obj.get("Size", 0) > 0
        ]
        if not parquet_keys:
            missing.append(vehicle)
        else:
            print(f"[READY] {vehicle:<6} -> {parquet_keys[0]}")

    if missing:
        print(
            f"[SKIP] {year_month} is incomplete in Bronze (missing: {missing}). "
            "Short-circuiting downstream Silver & Gold tasks cleanly."
        )
        return False

    print(f"[OK] All 4 Bronze Parquet files verified for {year_month}.")
    return True


def analyze_gold_schema() -> None:
    """Refresh PostgreSQL statistics on all gold.* tables and materialized views."""
    conn = psycopg2.connect(
        host=os.getenv("ANALYTICS_PG_HOST", os.getenv("POSTGRES_HOST", "postgres")),
        port=int(os.getenv("ANALYTICS_PG_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user=os.getenv("ANALYTICS_PG_USER", os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv("ANALYTICS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "airflow")),
    )
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT relname, relkind
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'gold'
                  AND c.relkind IN ('r', 'm')
                ORDER BY c.relname;
                """
            )
            objects = cur.fetchall()
            for relname, relkind in objects:
                kind_lbl = "MV" if relkind == "m" else "TABLE"
                cur.execute(f'ANALYZE gold."{relname}";')
                print(f"[ANALYZE] {kind_lbl:<5} gold.{relname}")
    finally:
        conn.close()


default_args = {
    "owner": "data_engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="nyc_tlc_monthly_etl",
    description="End-to-end NYC TLC Medallion Pipeline (Bronze -> Silver -> 4 Gold Marts -> ANALYZE)",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="0 6 10 * *",   # 10th of each month at 06:00 UTC
    catchup=False,
    max_active_runs=1,        # Strictly 1 month at a time to protect laptop RAM
    is_paused_upon_creation=True,
    params={
        "year_month": Param(
            default="",
            type=["string", "null"],
            pattern=r"^$|^\d{4}-(0[1-9]|1[0-2])$",
            title="Target Month (YYYY-MM)",
            description=(
                "Enter a specific month (e.g., 2026-01) for a manual run. "
                "Leave blank to default to 2 months before the scheduled interval."
            ),
        )
    },
    tags=["nyc-tlc", "bronze", "silver", "gold", "production"],
) as dag:

    # Manual trigger: {"year_month": "2026-01"} (via Play UI form or --conf)
    # Scheduled run / blank param: defaults to 2 months prior (matches TLC publishing lag)
    target_month = (
        "{{ params.year_month or dag_run.conf.get('year_month') "
        "or data_interval_end.subtract(months=2).strftime('%Y-%m') }}"
    )

    ingest_bronze = BashOperator(
        task_id="ingest_tlc_to_minio_bronze",
        bash_command=f"python -u -m src.ingestion.download_tlc --year-month {target_month}",
    )

    verify_bronze = ShortCircuitOperator(
        task_id="check_all_4_bronze_files",
        python_callable=check_all_4_bronze_files,
        op_kwargs={"year_month": target_month},
    )

    build_silver = BashOperator(
        task_id="build_silver_delta",
        bash_command=f"python -u -m src.spark_jobs.silver.build_silver --month {target_month}",
    )

    # Runs FIRST so gold.market_coverage releases the month for Pages 2, 3, and 4
    build_gold_market = BashOperator(
        task_id="build_gold_market",
        bash_command=f"python -u -m src.spark_jobs.gold.build_market_landscape --month {target_month}",
    )

    build_gold_geo = BashOperator(
        task_id="build_gold_geo",
        bash_command=f"python -u -m src.spark_jobs.gold.build_geo_landscape --month {target_month}",
    )

    build_gold_temporal = BashOperator(
        task_id="build_gold_temporal",
        bash_command=f"python -u -m src.spark_jobs.gold.build_temporal_landscape --month {target_month}",
    )

    build_gold_financial = BashOperator(
        task_id="build_gold_financial",
        bash_command=f"python -u -m src.spark_jobs.gold.build_financial_landscape --month {target_month}",
    )

    analyze_gold = PythonOperator(
        task_id="analyze_gold_schema",
        python_callable=analyze_gold_schema,
    )

    (
        ingest_bronze
        >> verify_bronze
        >> build_silver
        >> build_gold_market
        >> build_gold_geo
        >> build_gold_temporal
        >> build_gold_financial
        >> analyze_gold
    )
