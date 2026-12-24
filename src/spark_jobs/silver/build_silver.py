import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

from src.spark_jobs.spark_session import get_spark_session
from src.spark_jobs.silver.common_rules import (
    apply_hard_quarantine_rules,
    compute_audit_counts,
    expected_days_in_month,
    standardize_columns,
    write_file_control_row,
    write_quarantine_partition,
    write_silver_partition,
)


# Standardized column contracts: (raw_name, silver_name, spark_type, is_optional)
VEHICLE_CONFIGS = {
    "yellow": {
        "service_code": "YELLOW",
        "file_prefix": "yellow_tripdata",
        "silver_table": "yellow_trips",
        "has_payment_type": True,
        "has_total_amount": True,
        "columns": [
            ("tpep_pickup_datetime", "pickup_datetime", "timestamp", False),
            ("tpep_dropoff_datetime", "dropoff_datetime", "timestamp", False),
            ("PULocationID", "pu_location_id", "smallint", False),
            ("DOLocationID", "do_location_id", "smallint", False),
            ("VendorID", "vendor_id", "smallint", False),
            ("RatecodeID", "ratecode_id", "smallint", False),
            ("store_and_fwd_flag", "store_and_fwd_flag", "string", False),
            ("passenger_count", "passenger_count", "smallint", False),
            ("payment_type", "payment_type", "smallint", False),
            ("trip_distance", "trip_distance_miles", "double", False),
            ("fare_amount", "fare_amount", "double", False),
            ("extra", "extra", "double", False),
            ("mta_tax", "mta_tax", "double", False),
            ("tip_amount", "tip_amount", "double", False),
            ("tolls_amount", "tolls_amount", "double", False),
            ("improvement_surcharge", "improvement_surcharge", "double", False),
            ("congestion_surcharge", "congestion_surcharge", "double", False),
            ("Airport_fee", "airport_fee", "double", False),
            ("cbd_congestion_fee", "cbd_congestion_fee", "double", True),
            ("total_amount", "total_amount", "double", False),
        ],
    },
    "green": {
        "service_code": "GREEN",
        "file_prefix": "green_tripdata",
        "silver_table": "green_trips",
        "has_payment_type": True,
        "has_total_amount": True,
        # ehail_fee intentionally dropped (100% NULL in pilot)
        "columns": [
            ("lpep_pickup_datetime", "pickup_datetime", "timestamp", False),
            ("lpep_dropoff_datetime", "dropoff_datetime", "timestamp", False),
            ("PULocationID", "pu_location_id", "smallint", False),
            ("DOLocationID", "do_location_id", "smallint", False),
            ("VendorID", "vendor_id", "smallint", False),
            ("RatecodeID", "ratecode_id", "smallint", False),
            ("store_and_fwd_flag", "store_and_fwd_flag", "string", False),
            ("passenger_count", "passenger_count", "smallint", False),
            ("payment_type", "payment_type", "smallint", False),
            ("trip_type", "trip_type", "smallint", False),
            ("trip_distance", "trip_distance_miles", "double", False),
            ("fare_amount", "fare_amount", "double", False),
            ("extra", "extra", "double", False),
            ("mta_tax", "mta_tax", "double", False),
            ("tip_amount", "tip_amount", "double", False),
            ("tolls_amount", "tolls_amount", "double", False),
            ("improvement_surcharge", "improvement_surcharge", "double", False),
            ("congestion_surcharge", "congestion_surcharge", "double", False),
            ("cbd_congestion_fee", "cbd_congestion_fee", "double", True),
            ("total_amount", "total_amount", "double", False),
        ],
    },
    "fhv": {
        "service_code": "FHV",
        "file_prefix": "fhv_tripdata",
        "silver_table": "fhv_trips",
        "has_payment_type": False,
        "has_total_amount": False,
        # SR_Flag intentionally dropped (100% NULL in pilot)
        "columns": [
            ("pickup_datetime", "pickup_datetime", "timestamp", False),
            ("dropOff_datetime", "dropoff_datetime", "timestamp", False),
            ("PUlocationID", "pu_location_id", "smallint", False),
            ("DOlocationID", "do_location_id", "smallint", False),
            ("dispatching_base_num", "dispatching_base_num", "string", False),
            ("Affiliated_base_number", "affiliated_base_num", "string", False),
        ],
    },
    "hvfhv": {
        "service_code": "HVFHV",
        "file_prefix": "fhvhv_tripdata",
        "silver_table": "hvfhv_trips",
        "has_payment_type": False,
        "has_total_amount": False,
        # trip_time intentionally dropped (redundant with dropoff - pickup)
        "columns": [
            ("pickup_datetime", "pickup_datetime", "timestamp", False),
            ("dropoff_datetime", "dropoff_datetime", "timestamp", False),
            ("PULocationID", "pu_location_id", "smallint", False),
            ("DOLocationID", "do_location_id", "smallint", False),
            ("hvfhs_license_num", "hvfhs_license_num", "string", False),
            ("dispatching_base_num", "dispatching_base_num", "string", False),
            ("originating_base_num", "originating_base_num", "string", False),
            ("request_datetime", "request_datetime", "timestamp", False),
            ("on_scene_datetime", "on_scene_datetime", "timestamp", False),
            ("trip_miles", "trip_distance_miles", "double", False),
            ("base_passenger_fare", "fare_amount", "double", False),
            ("tolls", "tolls_amount", "double", False),
            ("bcf", "bcf_amount", "double", False),
            ("sales_tax", "sales_tax", "double", False),
            ("congestion_surcharge", "congestion_surcharge", "double", False),
            ("airport_fee", "airport_fee", "double", False),
            ("cbd_congestion_fee", "cbd_congestion_fee", "double", True),
            ("tips", "tip_amount", "double", False),
            ("driver_pay", "driver_pay", "double", False),
            ("shared_request_flag", "shared_request_flag", "string", False),
            ("shared_match_flag", "shared_match_flag", "string", False),
            ("access_a_ride_flag", "access_a_ride_flag", "string", False),
            ("wav_request_flag", "wav_request_flag", "string", False),
            ("wav_match_flag", "wav_match_flag", "string", False),
        ],
    },
}


def load_ready_keys(spark: SparkSession, control_path: str) -> set[tuple[str, str]]:
    """Return {(year_month, service_code)} already marked READY so reruns can skip them."""
    try:
        rows = (
            spark.read.format("delta")
            .load(control_path)
            .filter("status = 'READY'")
            .select("year_month", "service_code")
            .collect()
        )
        return {(r["year_month"], r["service_code"]) for r in rows}
    except AnalysisException:
        return set()


def process_one_file(
    spark: SparkSession,
    bucket: str,
    vehicle: str,
    year_month: str,
) -> None:
    cfg = VEHICLE_CONFIGS[vehicle]
    service_code = cfg["service_code"]
    source_file = f"{cfg['file_prefix']}_{year_month}.parquet"

    bronze_path = f"s3a://{bucket}/bronze/trips/vehicle_type={vehicle}/year_month={year_month}/{source_file}"
    silver_path = f"s3a://{bucket}/silver/{cfg['silver_table']}"
    quarantine_path = f"s3a://{bucket}/silver/quarantine_trips"
    control_path = f"s3a://{bucket}/silver/file_control"

    print(f"\n--> Processing {service_code} {year_month} ({source_file})...")

    try:
        raw_df = spark.read.parquet(bronze_path)
    except AnalysisException:
        print(f"    [MISSING] Bronze file not found: {bronze_path}")
        write_file_control_row(
            spark,
            control_path,
            year_month,
            service_code,
            source_file,
            {
                "source_rows": 0,
                "bad_pickup_rows": 0,
                "outside_month_rows": 0,
                "void_rows": 0,
                "eligible_rows": 0,
                "negative_total_rows": None,
                "expected_days": expected_days_in_month(year_month),
                "observed_days": 0,
                "status": "MISSING",
            },
        )
        return

    # 1. Standardize column names and types
    std_df = standardize_columns(raw_df, service_code, year_month, cfg["columns"])

    # 2. Apply ONLY the 3 Page 1 hard quarantine rules
    classified_df = apply_hard_quarantine_rules(
        std_df,
        year_month=year_month,
        has_payment_type=cfg["has_payment_type"],
    )

    # 3. Compute exact accounting & coverage counts in 1 pass
    audit = compute_audit_counts(
        classified_df,
        year_month=year_month,
        has_total_amount=cfg["has_total_amount"],
    )

    quarantine_count = (
        audit["bad_pickup_rows"] + audit["outside_month_rows"] + audit["void_rows"]
    )

    # 4. Write eligible rows to Silver Delta (unless row accounting failed)
    if audit["status"] != "UNBALANCED":
        eligible_df = classified_df.filter("rejection_reason IS NULL").drop("rejection_reason")
        write_silver_partition(eligible_df, silver_path, year_month)

    # 5. Write quarantined rows (skips full scan automatically when quarantine_count == 0)
    write_quarantine_partition(
        spark=spark,
        classified_df=classified_df,
        quarantine_path=quarantine_path,
        service_code=service_code,
        year_month=year_month,
        source_file=source_file,
        quarantine_rows=quarantine_count,
        has_payment_type=cfg["has_payment_type"],
        has_total_amount=cfg["has_total_amount"],
    )

    # 6. Record file_control audit row
    write_file_control_row(
        spark=spark,
        control_path=control_path,
        year_month=year_month,
        service_code=service_code,
        source_file=source_file,
        audit=audit,
    )

    print(
        f"    [{audit['status']}] source={audit['source_rows']:,} | "
        f"eligible={audit['eligible_rows']:,} | "
        f"quarantined={quarantine_count:,} "
        f"(null_pu={audit['bad_pickup_rows']}, out_mo={audit['outside_month_rows']}, void={audit['void_rows']}) | "
        f"days={audit['observed_days']}/{audit['expected_days']}"
    )
    spark.catalog.clearCache()


def expand_months(months: list[str] | None, years: list[int] | None) -> list[str]:
    result = []
    if months:
        result.extend(months)
    if years:
        for y in years:
            for m in range(1, 13):
                result.append(f"{y}-{m:02d}")
    return sorted(set(result))


def main():
    parser = argparse.ArgumentParser(description="Build lean Page 1 Silver Delta tables.")
    parser.add_argument("--month", nargs="+", help="Specific YYYY-MM months (e.g. 2024-01 2024-02)")
    parser.add_argument("--year", nargs="+", type=int, help="Full calendar years (e.g. 2024 2025)")
    parser.add_argument(
        "--service",
        nargs="+",
        choices=["yellow", "green", "fhv", "hvfhv"],
        default=["yellow", "green", "fhv", "hvfhv"],
        help="Services to process (default: all 4)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Reprocess months even if already marked READY in file_control",
    )
    args = parser.parse_args()

    target_months = expand_months(args.month, args.year)
    if not target_months:
        raise SystemExit("Please pass --month YYYY-MM or --year YYYY (e.g. --month 2024-01).")

    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    control_path = f"s3a://{bucket}/silver/file_control"

    spark = get_spark_session("build_silver_page1")
    try:
        ready_keys = set() if args.force else load_ready_keys(spark, control_path)

        for ym in target_months:
            for vehicle in args.service:
                service_code = VEHICLE_CONFIGS[vehicle]["service_code"]
                if (ym, service_code) in ready_keys:
                    print(f"--> Skipping {service_code} {ym} (already READY; use --force to rerun)")
                    continue
                process_one_file(spark, bucket, vehicle, ym)

        print("\n=== Silver File Control Summary ===")
        spark.read.format("delta").load(control_path).orderBy("year_month", "service_code").show(
            120, truncate=False
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
