import hashlib
import json
import os
import re
import sys

import boto3
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


def list_bronze_parquet_files(bucket_name: str) -> list[dict]:
    """List every Parquet file currently stored under bronze/trips/ in MinIO."""
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )

    paginator = s3.get_paginator("list_objects_v2")
    files = []
    key_pattern = re.compile(r"bronze/trips/vehicle_type=([^/]+)/year_month=([^/]+)/(.+\.parquet)$")

    for page in paginator.paginate(Bucket=bucket_name, Prefix="bronze/trips/"):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            match = key_pattern.match(key)
            if match:
                files.append({
                    "vehicle": match.group(1),
                    "year_month": match.group(2),
                    "filename": match.group(3),
                    "s3_key": key,
                    "s3a_path": f"s3a://{bucket_name}/{key}",
                    "size_mb": round(obj["Size"] / (1024 * 1024), 2),
                })

    return sorted(files, key=lambda x: (x["vehicle"], x["year_month"]))


def find_col(df: DataFrame, candidates: list[str]) -> str | None:
    """Case-insensitive lookup so TLC casing quirks never crash the profiler."""
    lower_map = {c.lower(): c for c in df.columns}
    for name in candidates:
        if name.lower() in lower_map:
            return lower_map[name.lower()]
    return None


def schema_fingerprint(df: DataFrame) -> str:
    """Create a short hash of sorted (column_name, physical_type) pairs."""
    pairs = sorted((f.name, f.dataType.simpleString()) for f in df.schema)
    return hashlib.md5(json.dumps(pairs).encode()).hexdigest()[:10]


def pct(part: int | None, total: int) -> str:
    if part is None or total == 0:
        return "0.00%"
    return f"{(part / total) * 100:.2f}%"


def profile_single_file(spark, file_info: dict) -> dict:
    """Run all data-inconsistency checks on one Bronze file in a single Spark pass."""
    df = spark.read.parquet(file_info["s3a_path"])
    vehicle = file_info["vehicle"]
    ym = file_info["year_month"]

    # Locate key columns regardless of dataset naming differences
    pu_ts_col = find_col(df, ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"])
    do_ts_col = find_col(df, ["tpep_dropoff_datetime", "lpep_dropoff_datetime", "dropoff_datetime", "dropOff_datetime"])
    pu_loc_col = find_col(df, ["PULocationID", "PUlocationID"])
    do_loc_col = find_col(df, ["DOLocationID", "DOlocationID"])
    dist_col = find_col(df, ["trip_distance", "trip_miles"])
    pay_col = find_col(df, ["payment_type"])
    fare_col = find_col(df, ["fare_amount", "base_passenger_fare"])
    total_col = find_col(df, ["total_amount"])
    pass_col = find_col(df, ["passenger_count"])
    cbd_col = find_col(df, ["cbd_congestion_fee"])
    req_src_col = find_col(df, ["request_source"])
    req_ts_col = find_col(df, ["request_datetime"])
    driver_pay_col = find_col(df, ["driver_pay"])
    license_col = find_col(df, ["hvfhs_license_num"])

    # Helper to safely build SUM(CASE WHEN cond THEN 1 ELSE 0 END)
    def count_if(cond, alias):
        return F.sum(F.when(cond, 1).otherwise(0)).alias(alias)

    pu_ts = F.col(pu_ts_col).cast("timestamp")
    do_ts = F.col(do_ts_col).cast("timestamp")
    dur_sec = F.unix_timestamp(do_ts) - F.unix_timestamp(pu_ts)
    pu_loc = F.col(pu_loc_col).cast("int")
    do_loc = F.col(do_loc_col).cast("int")

    aggs = [
        F.count("*").alias("total_rows"),
        # 1. Timestamp & calendar checks
        count_if(pu_ts.isNull(), "null_pickup"),
        count_if(do_ts.isNull(), "null_dropoff"),
        count_if(pu_ts.isNotNull() & (F.date_format(pu_ts, "yyyy-MM") != ym), "outside_month_pickup"),
        F.countDistinct(
            F.when(F.date_format(pu_ts, "yyyy-MM") == ym, F.to_date(pu_ts))
        ).alias("observed_in_month_days"),
        # 2. Duration checks (only where both timestamps exist)
        count_if(pu_ts.isNotNull() & do_ts.isNotNull() & (dur_sec <= 0), "dur_zero_or_neg"),
        count_if(pu_ts.isNotNull() & do_ts.isNotNull() & (dur_sec > 0) & (dur_sec < 60), "dur_under_60s"),
        count_if(pu_ts.isNotNull() & do_ts.isNotNull() & (dur_sec > 14400), "dur_over_4h"),
        # 3. Location checks
        count_if(pu_loc.isNull(), "null_pu_loc"),
        count_if(do_loc.isNull(), "null_do_loc"),
        count_if(pu_loc == 264, "pu_264_unknown"),
        count_if(pu_loc == 265, "pu_265_outside_nyc"),
        count_if(pu_loc.isNotNull() & ((pu_loc < 1) | (pu_loc > 265)), "pu_out_of_range"),
        count_if(do_loc.isNotNull() & ((do_loc < 1) | (do_loc > 265)), "do_out_of_range"),
    ]

    # 4. Distance checks (Yellow, Green, HVFHV)
    if dist_col:
        dist = F.col(dist_col).cast("double")
        aggs.extend([
            count_if(dist.isNull(), "null_distance"),
            count_if(dist <= 0, "zero_or_neg_distance"),
            count_if(dist > 200, "over_200mi_distance"),
        ])

    # 5. Taxi payment, fare & Flex Fare checks (Yellow, Green)
    if pay_col:
        pay = F.col(pay_col).cast("int")
        aggs.extend([
            count_if(pay.isNull(), "null_payment_type"),
            count_if(pay == 0, "flex_fare_type_0"),
            count_if(pay == 6, "void_type_6"),
        ])
    if fare_col:
        fare = F.col(fare_col).cast("double")
        aggs.extend([
            count_if(fare.isNull(), "null_base_fare"),
            count_if(fare < 0, "neg_base_fare"),
            count_if(fare == 0, "zero_base_fare"),
        ])
    if total_col:
        tot = F.col(total_col).cast("double")
        aggs.append(count_if(tot < 0, "neg_total_amount"))
    if pass_col:
        pax = F.col(pass_col).cast("double")
        aggs.extend([
            count_if(pax.isNull(), "null_passenger_count"),
            count_if(pax == 0, "zero_passenger_count"),
        ])

    # 6. New 2025/2026 columns (cbd_congestion_fee, request_source)
    if cbd_col:
        cbd = F.col(cbd_col).cast("double")
        aggs.extend([
            count_if(cbd.isNull(), "null_cbd_fee"),
            count_if(cbd < 0, "neg_cbd_fee"),
            count_if(cbd > 0, "pos_cbd_fee"),
        ])
    if req_src_col:
        aggs.append(count_if(F.col(req_src_col).isNotNull(), "non_null_request_source"))

    # 7. HVFHV-specific wait time & driver pay checks
    if req_ts_col:
        wait_sec = F.unix_timestamp(pu_ts) - F.unix_timestamp(F.col(req_ts_col).cast("timestamp"))
        aggs.extend([
            count_if(F.col(req_ts_col).isNull(), "null_request_ts"),
            count_if(wait_sec < 0, "neg_wait_time"),
            count_if(wait_sec > 7200, "wait_over_2h"),
        ])
    if driver_pay_col:
        dpay = F.col(driver_pay_col).cast("double")
        aggs.append(count_if(dpay < 0, "neg_driver_pay"))

    metrics = df.agg(*aggs).collect()[0].asDict()

    # Optional distinct HVFHV license codes
    licenses = []
    if license_col:
        licenses = [
            r[0] for r in df.select(license_col).distinct().collect()
        ]

    return {
        "file_info": file_info,
        "col_count": len(df.columns),
        "schema_hash": schema_fingerprint(df),
        "schema": [(f.name, f.dataType.simpleString()) for f in df.schema],
        "has_cbd_fee": cbd_col is not None,
        "has_request_source": req_src_col is not None,
        "licenses": sorted([str(x) for x in licenses]),
        "metrics": metrics,
    }


def print_markdown_report(results: list[dict]) -> None:
    print("# Bronze Data Quality & Schema Profile Report\n")
    print(f"Total Bronze Parquet files scanned: **{len(results)}**\n")

    # Section 1: Schema Drift Overview
    print("## 1. Schema & Column Drift Overview\n")
    print("| Vehicle | Month | Size (MB) | Rows | Cols | Schema Hash | `cbd_congestion_fee` | `request_source` | In-Month Days |")
    print("| :--- | :--- | ---: | ---: | ---: | :--- | :---: | :---: | ---: |")
    for r in results:
        fi = r["file_info"]
        m = r["metrics"]
        print(
            f"| {fi['vehicle']} | {fi['year_month']} | {fi['size_mb']:.1f} | "
            f"{m['total_rows']:,} | {r['col_count']} | `{r['schema_hash']}` | "
            f"{'Yes' if r['has_cbd_fee'] else 'No'} | "
            f"{'Yes' if r['has_request_source'] else 'No'} | "
            f"{m['observed_in_month_days']} |"
        )

    # Section 2: Core Inconsistencies (Timestamps, Durations, Locations)
    print("\n## 2. Core Inconsistencies (Timestamps, Durations & Locations)\n")
    print("| Vehicle | Month | Null PU TS | Null DO TS | Outside Month | Dur <= 0s | Dur < 60s | Dur > 4h | Null PU Loc | Null DO Loc | PU=264 (Unk) | PU=265 (OutNYC) |")
    print("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in results:
        fi = r["file_info"]
        m = r["metrics"]
        tot = m["total_rows"]
        print(
            f"| {fi['vehicle']} | {fi['year_month']} | "
            f"{m['null_pickup']:,} | {m['null_dropoff']:,} | {m['outside_month_pickup']:,} | "
            f"{m['dur_zero_or_neg']:,} ({pct(m['dur_zero_or_neg'], tot)}) | "
            f"{m['dur_under_60s']:,} ({pct(m['dur_under_60s'], tot)}) | "
            f"{m['dur_over_4h']:,} | "
            f"{m['null_pu_loc']:,} ({pct(m['null_pu_loc'], tot)}) | "
            f"{m['null_do_loc']:,} ({pct(m['null_do_loc'], tot)}) | "
            f"{m['pu_264_unknown']:,} | {m['pu_265_outside_nyc']:,} |"
        )

    # Section 3: Distance, Fare, Payment & HVFHV Anomalies
    print("\n## 3. Dataset-Specific Anomalies (Distance, Fares, Payments & Wait Times)\n")
    for r in results:
        fi = r["file_info"]
        m = r["metrics"]
        tot = m["total_rows"]
        print(f"### `{fi['vehicle']}` — `{fi['year_month']}` ({tot:,} rows)")
        if "zero_or_neg_distance" in m:
            print(
                f"- **Distance:** null={m['null_distance']:,}, "
                f"<=0 mi={m['zero_or_neg_distance']:,} ({pct(m['zero_or_neg_distance'], tot)}), "
                f">200 mi={m['over_200mi_distance']:,}"
            )
        if "flex_fare_type_0" in m:
            print(
                f"- **Payments (Taxi):** void(6)={m['void_type_6']:,}, "
                f"flex_fare(0)={m['flex_fare_type_0']:,} ({pct(m['flex_fare_type_0'], tot)}), "
                f"null={m['null_payment_type']:,}"
            )
        if "neg_base_fare" in m:
            neg_tot = f", neg_total_amount={m['neg_total_amount']:,}" if "neg_total_amount" in m else ""
            print(
                f"- **Fares:** null_base={m['null_base_fare']:,}, "
                f"neg_base={m['neg_base_fare']:,}, zero_base={m['zero_base_fare']:,}{neg_tot}"
            )
        if "null_passenger_count" in m:
            print(
                f"- **Passengers:** null={m['null_passenger_count']:,} ({pct(m['null_passenger_count'], tot)}), "
                f"zero={m['zero_passenger_count']:,}"
            )
        if "pos_cbd_fee" in m:
            print(
                f"- **CBD Congestion Fee:** positive={m['pos_cbd_fee']:,} ({pct(m['pos_cbd_fee'], tot)}), "
                f"negative={m['neg_cbd_fee']:,}, null={m['null_cbd_fee']:,}"
            )
        if "non_null_request_source" in m:
            print(f"- **request_source:** non-null={m['non_null_request_source']:,}")
        if "neg_wait_time" in m:
            print(
                f"- **HVFHV Wait & Driver Pay:** null_req_ts={m['null_request_ts']:,}, "
                f"neg_wait={m['neg_wait_time']:,}, wait>2h={m['wait_over_2h']:,}, "
                f"neg_driver_pay={m['neg_driver_pay']:,}, licenses={r['licenses']}"
            )
        print()

    # Section 4: Exact Schemas per Unique (Vehicle, Hash)
    print("## 4. Exact Physical Schemas Observed\n")
    seen = set()
    for r in results:
        fi = r["file_info"]
        key = (fi["vehicle"], r["schema_hash"])
        if key in seen:
            continue
        seen.add(key)
        print(f"### `{fi['vehicle']}` (hash `{r['schema_hash']}` — first seen in `{fi['year_month']}`)")
        cols_str = ", ".join(f"`{name}` ({dtype})" for name, dtype in r["schema"])
        print(cols_str + "\n")


def main():
    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    files = list_bronze_parquet_files(bucket)
    if not files:
        print(f"No Parquet files found in s3://{bucket}/bronze/trips/", file=sys.stderr)
        sys.exit(1)

    print(f"Found {len(files)} Bronze files. Starting PySpark profiler...", file=sys.stderr)
    spark = get_spark_session("bronze_data_profiler")
    results = []

    try:
        for idx, file_info in enumerate(files, start=1):
            print(
                f"[{idx}/{len(files)}] Profiling {file_info['vehicle']} {file_info['year_month']} "
                f"({file_info['size_mb']} MB)...",
                file=sys.stderr,
            )
            results.append(profile_single_file(spark, file_info))
    finally:
        spark.stop()

    print_markdown_report(results)


if __name__ == "__main__":
    main()
