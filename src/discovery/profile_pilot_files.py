import json
import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


BUCKET = os.getenv("MINIO_BUCKET", "nyc-tlc")
PILOT_MONTHS = ["2024-12", "2025-01", "2026-01"]
VEHICLES = ["yellow", "green", "fhv", "hvfhv"]
REPORT_OUTPUT_PATH = "/opt/airflow/logs/pilot_profile_report.json"


def find_col(df: DataFrame, candidates: list[str]) -> str | None:
    """Find the first matching column name in df (case-insensitive)."""
    lookup = {c.lower(): c for c in df.columns}
    for name in candidates:
        if name.lower() in lookup:
            return lookup[name.lower()]
    return None


def pct(part: int | None, total: int) -> float:
    """Safely calculate a percentage rounded to 2 decimal places."""
    if not total or part is None:
        return 0.0
    return round((part / total) * 100.0, 2)


def profile_one_file(spark, vehicle: str, year_month: str, manhattan_ids: list[int]) -> dict:
    """Profile one Bronze Parquet file in a single Spark pass."""
    path = f"s3a://{BUCKET}/bronze/trips/vehicle_type={vehicle}/year_month={year_month}/"
    df = spark.read.parquet(path)

    # 1. Capture exact column names & Spark physical data types
    schema_dict = {field.name: field.dataType.simpleString() for field in df.schema}

    # 2. Locate key columns dynamically (handles naming/casing drift cleanly)
    pu_ts_col = find_col(df, ["tpep_pickup_datetime", "lpep_pickup_datetime", "pickup_datetime"])
    do_ts_col = find_col(df, ["tpep_dropoff_datetime", "lpep_dropoff_datetime", "dropoff_datetime", "dropOff_datetime"])
    pu_loc_col = find_col(df, ["PULocationID", "PUlocationID"])
    do_loc_col = find_col(df, ["DOLocationID", "DOlocationID"])
    dist_col = find_col(df, ["trip_distance", "trip_miles"])
    pay_col = find_col(df, ["payment_type"])
    pax_col = find_col(df, ["passenger_count"])
    cbd_col = find_col(df, ["cbd_congestion_fee"])
    req_src_col = find_col(df, ["request_source"])
    ehail_col = find_col(df, ["ehail_fee"])
    req_ts_col = find_col(df, ["request_datetime"])
    on_scene_col = find_col(df, ["on_scene_datetime"])
    license_col = find_col(df, ["hvfhs_license_num"])

    # 3. Prepare temporary standardized expressions for single-pass aggregation
    pu_ts = F.col(pu_ts_col).cast("timestamp")
    do_ts = F.col(do_ts_col).cast("timestamp")
    pu_loc = F.col(pu_loc_col).cast("int")
    do_loc = F.col(do_loc_col).cast("int")
    dur_sec = F.unix_timestamp(do_ts) - F.unix_timestamp(pu_ts)

    valid_ts = pu_ts.isNotNull() & do_ts.isNotNull()
    right_month = F.date_format(pu_ts, "yyyy-MM") == year_month
    valid_dur = (dur_sec >= 60) & (dur_sec <= 14400)
    silver_kept = valid_ts & right_month & valid_dur

    agg_exprs = [
        F.count("*").alias("raw_rows"),
        F.sum(F.when(~valid_ts, 1).otherwise(0)).alias("dropped_null_ts"),
        F.sum(F.when(valid_ts & ~right_month, 1).otherwise(0)).alias("dropped_wrong_month"),
        F.sum(F.when(valid_ts & right_month & ~valid_dur, 1).otherwise(0)).alias("dropped_invalid_dur"),
        F.sum(F.when(silver_kept, 1).otherwise(0)).alias("silver_kept_rows"),
        F.sum(F.when(pu_loc.isNull(), 1).otherwise(0)).alias("null_pu"),
        F.sum(F.when(do_loc.isNull(), 1).otherwise(0)).alias("null_do"),
        F.sum(F.when(pu_loc == 264, 1).otherwise(0)).alias("pu_264_unknown"),
        F.sum(F.when(pu_loc == 265, 1).otherwise(0)).alias("pu_265_outside"),
    ]

    # Optional dataset-specific checks
    if dist_col:
        dist = F.col(dist_col).cast("double")
        agg_exprs.append(
            F.sum(F.when((dist > 0) & (dist <= 200), 1).otherwise(0)).alias("valid_dist_rows")
        )
    if cbd_col:
        cbd = F.col(cbd_col).cast("double")
        agg_exprs.extend([
            F.sum(F.when(cbd.isNotNull(), 1).otherwise(0)).alias("cbd_non_null"),
            F.sum(F.when(cbd > 0, 1).otherwise(0)).alias("cbd_positive"),
        ])
    if req_src_col:
        agg_exprs.append(
            F.sum(F.when(F.col(req_src_col).isNotNull(), 1).otherwise(0)).alias("req_source_non_null")
        )
    if pay_col:
        pay = F.col(pay_col).cast("int")
        agg_exprs.append(F.sum(F.when(pay == 0, 1).otherwise(0)).alias("flex_fare_rows"))
        if pax_col:
            agg_exprs.extend([
                F.sum(F.when((pay == 0) & F.col(pax_col).isNull(), 1).otherwise(0)).alias("flex_null_pax"),
                F.sum(F.when((pay != 0) & F.col(pax_col).isNull(), 1).otherwise(0)).alias("non_flex_null_pax"),
            ])
    if ehail_col:
        agg_exprs.append(F.sum(F.when(F.col(ehail_col).isNotNull(), 1).otherwise(0)).alias("ehail_non_null"))
    if req_ts_col:
        wait_sec = F.unix_timestamp(pu_ts) - F.unix_timestamp(F.col(req_ts_col).cast("timestamp"))
        agg_exprs.extend([
            F.sum(F.when(wait_sec < 0, 1).otherwise(0)).alias("neg_wait_rows"),
            F.sum(F.when((wait_sec >= 0) & (wait_sec <= 7200), 1).otherwise(0)).alias("valid_wait_rows"),
        ])
    if on_scene_col:
        agg_exprs.append(F.sum(F.when(F.col(on_scene_col).isNull(), 1).otherwise(0)).alias("null_on_scene"))
    if vehicle == "hvfhv":
        is_mhtn = pu_loc.isin(manhattan_ids)
        agg_exprs.extend([
            F.sum(F.when(is_mhtn, 1).otherwise(0)).alias("raw_manhattan_pickups"),
            F.sum(F.when(is_mhtn & silver_kept, 1).otherwise(0)).alias("silver_manhattan_pickups"),
        ])

    # Execute the single Spark pass
    row = df.agg(*agg_exprs).collect()[0].asDict()
    total = row["raw_rows"]

    profile = {
        "vehicle": vehicle,
        "year_month": year_month,
        "column_count": len(schema_dict),
        "schema": schema_dict,
        "raw_rows": total,
        "silver_kept_rows": row["silver_kept_rows"],
        "kept_pct": pct(row["silver_kept_rows"], total),
        "drops": {
            "null_ts": row["dropped_null_ts"],
            "wrong_month": row["dropped_wrong_month"],
            "invalid_duration": row["dropped_invalid_dur"],
        },
        "locations": {
            "null_pu_pct": pct(row["null_pu"], total),
            "null_do_pct": pct(row["null_do"], total),
            "pu_264_unknown": row["pu_264_unknown"],
            "pu_265_outside": row["pu_265_outside"],
        },
        "special_checks": {},
    }

    if dist_col:
        profile["special_checks"]["valid_distance_pct"] = pct(row["valid_dist_rows"], total)
    if cbd_col:
        profile["special_checks"]["cbd_fee_col_name"] = cbd_col
        profile["special_checks"]["cbd_non_null_pct"] = pct(row["cbd_non_null"], total)
        profile["special_checks"]["cbd_positive_pct"] = pct(row["cbd_positive"], total)
    if req_src_col:
        top_sources = (
            df.filter(F.col(req_src_col).isNotNull())
            .groupBy(req_src_col).count()
            .orderBy(F.desc("count")).limit(5).collect()
        )
        profile["special_checks"]["request_source_non_null_pct"] = pct(row["req_source_non_null"], total)
        profile["special_checks"]["request_source_top5"] = {str(r[0]): r[1] for r in top_sources}
    if pay_col:
        flex_rows = row["flex_fare_rows"]
        profile["special_checks"]["flex_fare_pct"] = pct(flex_rows, total)
        if pax_col:
            profile["special_checks"]["flex_null_pax_pct"] = pct(row["flex_null_pax"], flex_rows)
            profile["special_checks"]["non_flex_null_pax_pct"] = pct(row["non_flex_null_pax"], total - flex_rows)
    if ehail_col:
        profile["special_checks"]["ehail_fee_type"] = schema_dict[ehail_col]
        profile["special_checks"]["ehail_non_null_rows"] = row["ehail_non_null"]
    if req_ts_col:
        profile["special_checks"]["valid_wait_pct"] = pct(row["valid_wait_rows"], total)
        profile["special_checks"]["negative_wait_rows"] = row["neg_wait_rows"]
    if on_scene_col:
        profile["special_checks"]["null_on_scene_pct"] = pct(row["null_on_scene"], total)
    if license_col:
        lic_counts = df.groupBy(license_col).count().orderBy(F.desc("count")).collect()
        profile["special_checks"]["hvfhv_licenses"] = {str(r[0]): r[1] for r in lic_counts}
    if vehicle == "hvfhv":
        profile["special_checks"]["raw_manhattan_pickups"] = row["raw_manhattan_pickups"]
        profile["special_checks"]["silver_manhattan_pickups"] = row["silver_manhattan_pickups"]

    return profile


def print_schema_diffs(results_by_vehicle: dict) -> None:
    """Highlight any columns added, removed, or type-changed across the 3 pilot months."""
    print("\n" + "=" * 75)
    print("SCHEMA EVOLUTION DIFFS (2024-12 -> 2025-01 -> 2026-01)")
    print("=" * 75)

    for vehicle, months_map in results_by_vehicle.items():
        print(f"\n[{vehicle.upper()}]")
        for prev_m, curr_m in [("2024-12", "2025-01"), ("2025-01", "2026-01")]:
            s1 = months_map[prev_m]["schema"]
            s2 = months_map[curr_m]["schema"]
            added = sorted(set(s2) - set(s1))
            removed = sorted(set(s1) - set(s2))
            type_changed = {
                k: f"{s1[k]} -> {s2[k]}"
                for k in sorted(set(s1) & set(s2))
                if s1[k] != s2[k]
            }
            if not added and not removed and not type_changed:
                print(f"  {prev_m} -> {curr_m}: No schema changes ({len(s2)} cols)")
            else:
                print(f"  {prev_m} -> {curr_m}:")
                if added:
                    print(f"    + Added columns : {added}")
                if removed:
                    print(f"    - Removed cols  : {removed}")
                if type_changed:
                    print(f"    ~ Type changes  : {type_changed}")


def main():
    spark = get_spark_session("phase1_pilot_profiler")

    # Load Manhattan zone IDs from Bronze reference CSV
    zones_df = spark.read.option("header", True).csv(f"s3a://{BUCKET}/bronze/reference/taxi_zone_lookup.csv")
    manhattan_ids = [
        int(r["LocationID"])
        for r in zones_df.filter(F.col("Borough") == "Manhattan").select("LocationID").collect()
    ]
    print(f"[REF] Loaded taxi_zone_lookup.csv ({zones_df.count()} zones, {len(manhattan_ids)} in Manhattan)\n")

    results_by_vehicle = {v: {} for v in VEHICLES}

    for vehicle in VEHICLES:
        for ym in PILOT_MONTHS:
            print(f"[SCAN] Profiling {vehicle:<6} {ym} ...")
            profile = profile_one_file(spark, vehicle, ym, manhattan_ids)
            results_by_vehicle[vehicle][ym] = profile

            print(
                f"       rows={profile['raw_rows']:,} | kept={profile['kept_pct']}% | "
                f"cols={profile['column_count']} | null_pu={profile['locations']['null_pu_pct']}% | "
                f"null_do={profile['locations']['null_do_pct']}%"
            )
            if profile["special_checks"]:
                print(f"       checks={profile['special_checks']}")

    print_schema_diffs(results_by_vehicle)

    # Save full report (including exact schemas) to ./logs/pilot_profile_report.json
    with open(REPORT_OUTPUT_PATH, "w", encoding="utf-8") as f:
        json.dump(results_by_vehicle, f, indent=2)
    print(f"\n[SAVED] Full profile written to {REPORT_OUTPUT_PATH}")

    spark.stop()


if __name__ == "__main__":
    main()
