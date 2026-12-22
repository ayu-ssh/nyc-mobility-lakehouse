import os
import sys
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


PILOT_MONTHS = ["2024-12", "2025-01", "2026-01"]

NUMERIC_COLS = [
    "trip_miles",
    "trip_time",
    "base_passenger_fare",
    "tolls",
    "bcf",
    "sales_tax",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
    "tips",
    "driver_pay",
]

FLAG_COLS = [
    "shared_request_flag",
    "shared_match_flag",
    "access_a_ride_flag",
    "wav_request_flag",
    "wav_match_flag",
]

LICENSE_LABELS = {
    "HV0002": "Juno",
    "HV0003": "Uber",
    "HV0004": "Via",
    "HV0005": "Lyft",
}


def find_col(df: DataFrame, name: str) -> str | None:
    """Case-insensitive column lookup so minor TLC casing quirks never crash."""
    lower_map = {c.lower(): c for c in df.columns}
    return lower_map.get(name.lower())


def fmt_num(val) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, float):
        return f"{val:,.2f}"
    return f"{val:,}"


def pct(part: int | None, total: int) -> str:
    if part is None or total == 0:
        return "0.00%"
    return f"{(part / total) * 100:.2f}%"


def profile_hvfhv_month(spark, bucket: str, ym: str) -> None:
    # Note: folder is vehicle_type=hvfhv, TLC filename prefix is fhvhv_tripdata_
    path = f"s3a://{bucket}/bronze/trips/vehicle_type=hvfhv/year_month={ym}/fhvhv_tripdata_{ym}.parquet"
    df = spark.read.parquet(path)

    schema_types = ", ".join(f"`{f.name}` ({f.dataType.simpleString()})" for f in df.schema)

    pu_ts = F.col("pickup_datetime").cast("timestamp")
    do_ts = F.col("dropoff_datetime").cast("timestamp")
    req_ts = F.col("request_datetime").cast("timestamp")
    ons_ts = F.col("on_scene_datetime").cast("timestamp")

    dur_sec = F.unix_timestamp(do_ts) - F.unix_timestamp(pu_ts)
    wait_sec = F.unix_timestamp(pu_ts) - F.unix_timestamp(req_ts)
    trip_time_col = F.col("trip_time").cast("double")

    pu_loc = F.col("PULocationID").cast("int")
    do_loc = F.col("DOLocationID").cast("int")
    disp = F.col("dispatching_base_num")
    orig = F.col("originating_base_num")

    def count_if(cond, alias):
        return F.sum(F.when(cond, 1).otherwise(0)).alias(alias)

    # -------------------------------------------------------------------------
    # PASS 1: Single full-file aggregation covering timestamps, wait times,
    # locations, bases, all 11 numeric/money columns, and all 5 Y/N flags.
    # -------------------------------------------------------------------------
    aggs = [
        F.count("*").alias("total_rows"),
        # Timestamps & durations
        F.min(pu_ts).alias("min_pu"),
        F.max(pu_ts).alias("max_pu"),
        F.min(do_ts).alias("min_do"),
        F.max(do_ts).alias("max_do"),
        count_if(pu_ts.isNull(), "null_pu"),
        count_if(do_ts.isNull(), "null_do"),
        count_if(req_ts.isNull(), "null_req"),
        count_if(ons_ts.isNull(), "null_on_scene"),
        count_if(F.date_format(pu_ts, "yyyy-MM") != ym, "outside_month"),
        count_if(dur_sec <= 0, "dur_le_0"),
        count_if((dur_sec > 0) & (dur_sec < 60), "dur_under_60s"),
        count_if(dur_sec > 14400, "dur_over_4h"),
        F.min(dur_sec).alias("min_dur"),
        F.percentile_approx(dur_sec, [0.01, 0.05, 0.5, 0.95, 0.99, 0.999], 2000).alias("dur_pcts"),
        F.max(dur_sec).alias("max_dur"),
        # Compare reported trip_time vs (dropoff - pickup)
        count_if(F.abs(trip_time_col - dur_sec) > 5, "trip_time_diff_gt_5s"),
        # Wait time (pickup - request)
        count_if(wait_sec < 0, "neg_wait"),
        count_if(wait_sec == 0, "zero_wait"),
        count_if(wait_sec > 7200, "wait_over_2h"),
        F.min(wait_sec).alias("min_wait"),
        F.percentile_approx(wait_sec, [0.01, 0.05, 0.5, 0.95, 0.99, 0.999], 2000).alias("wait_pcts"),
        F.max(wait_sec).alias("max_wait"),
        # Inspect magnitude of negative waits specifically
        F.percentile_approx(
            F.when(wait_sec < 0, wait_sec), [0.05, 0.5, 0.95], 2000
        ).alias("neg_wait_pcts"),
        # Locations
        F.min(pu_loc).alias("min_pu_loc"),
        F.max(pu_loc).alias("max_pu_loc"),
        count_if(pu_loc.isNull(), "null_pu_loc"),
        count_if(pu_loc == 264, "pu_264"),
        count_if(pu_loc == 265, "pu_265"),
        F.min(do_loc).alias("min_do_loc"),
        F.max(do_loc).alias("max_do_loc"),
        count_if(do_loc.isNull(), "null_do_loc"),
        count_if(do_loc == 264, "do_264"),
        count_if(do_loc == 265, "do_265"),
        count_if(pu_loc.between(1, 263) & do_loc.between(1, 263), "both_nyc_loc"),
        # Base license columns
        F.countDistinct(F.upper(F.trim(disp))).alias("distinct_disp"),
        count_if(disp.isNull() | (F.trim(disp) == ""), "null_or_blank_disp"),
        F.countDistinct(F.upper(F.trim(orig))).alias("distinct_orig"),
        count_if(orig.isNull(), "null_orig"),
        count_if(orig.isNotNull() & (F.trim(orig) == ""), "blank_orig"),
    ]

    # Add all 11 numeric & money columns to Pass 1
    present_nums = [(c, find_col(df, c)) for c in NUMERIC_COLS]
    for label, actual in present_nums:
        if not actual:
            continue
        col = F.col(actual).cast("double")
        aggs.extend([
            count_if(col.isNull(), f"{label}__nulls"),
            count_if(col < 0, f"{label}__neg"),
            count_if(col == 0, f"{label}__zero"),
            F.min(col).alias(f"{label}__min"),
            F.percentile_approx(col, [0.01, 0.5, 0.99, 0.999], 2000).alias(f"{label}__pcts"),
            F.max(col).alias(f"{label}__max"),
        ])

    # Add all 5 Y/N flags to Pass 1 (catches 'Y', 'N', NULL, blank/space ' ', and other)
    for flag in FLAG_COLS:
        fcol = F.col(flag)
        aggs.extend([
            count_if(fcol == "Y", f"{flag}__Y"),
            count_if(fcol == "N", f"{flag}__N"),
            count_if(fcol.isNull(), f"{flag}__NULL"),
            count_if(fcol.isNotNull() & (F.trim(fcol) == ""), f"{flag}__BLANK"),
            count_if(
                fcol.isNotNull() & (F.trim(fcol) != "") & (~fcol.isin("Y", "N")),
                f"{flag}__OTHER",
            ),
        ])

    stats = df.agg(*aggs).collect()[0].asDict()
    total_rows = stats["total_rows"]

    # -------------------------------------------------------------------------
    # PASS 2: Compact breakdown by hvfhs_license_num (Uber vs Lyft)
    # Explains on_scene nulls, originating_base nulls, negative waits & zero/neg fares!
    # -------------------------------------------------------------------------
    platform_rows = (
        df.groupBy("hvfhs_license_num")
        .agg(
            F.count("*").alias("rows"),
            count_if(ons_ts.isNull(), "null_on_scene"),
            count_if(orig.isNull(), "null_orig"),
            count_if(wait_sec < 0, "neg_wait"),
            count_if(F.col("base_passenger_fare") < 0, "neg_fare"),
            count_if(F.col("base_passenger_fare") == 0, "zero_fare"),
            count_if(F.col("driver_pay") < 0, "neg_dpay"),
            count_if(F.col("shared_request_flag") == "Y", "shared_req"),
            count_if(F.col("access_a_ride_flag") == "Y", "aar_y"),
        )
        .orderBy(F.desc("rows"))
        .collect()
    )

    # -------------------------------------------------------------------------
    # Print Markdown Report for this Month
    # -------------------------------------------------------------------------
    print(f"## HVFHV — `{ym}` ({total_rows:,} rows, {len(df.columns)} columns)\n")
    print(f"**Physical Schema:** {schema_types}\n")

    # 1. Timestamps, Durations & Wait Times
    dp = stats["dur_pcts"] or [None] * 6
    wp = stats["wait_pcts"] or [None] * 6
    nwp = stats["neg_wait_pcts"] or [None] * 3
    print("### 1. Timestamps, Durations & Wait Times (seconds)")
    print(f"- **Pickup range:** `{stats['min_pu']}` to `{stats['max_pu']}` (nulls: `{stats['null_pu']:,}`, outside `{ym}`: `{stats['outside_month']:,}`)")
    print(f"- **Dropoff range:** `{stats['min_do']}` to `{stats['max_do']}` (nulls: `{stats['null_do']:,}`)")
    print(
        f"- **Request & On-Scene nulls:** `request_datetime` nulls=`{stats['null_req']:,}`, "
        f"`on_scene_datetime` nulls=`{stats['null_on_scene']:,}` ({pct(stats['null_on_scene'], total_rows)})"
    )
    print(
        f"- **Duration flags (`dropoff - pickup`):** zero/neg=`{stats['dur_le_0']:,}`, "
        f"1-59s=`{stats['dur_under_60s']:,}` ({pct(stats['dur_under_60s'], total_rows)}), "
        f"over 4h=`{stats['dur_over_4h']:,}`, "
        f"`|trip_time - dur_sec| > 5s`=`{stats['trip_time_diff_gt_5s']:,}` ({pct(stats['trip_time_diff_gt_5s'], total_rows)})"
    )
    print(
        f"- **Duration (sec):** min=`{fmt_num(stats['min_dur'])}`, "
        f"p01=`{fmt_num(dp[0])}`, p05=`{fmt_num(dp[1])}`, p50=`{fmt_num(dp[2])}`, "
        f"p95=`{fmt_num(dp[3])}`, p99=`{fmt_num(dp[4])}`, p99.9=`{fmt_num(dp[5])}`, "
        f"max=`{fmt_num(stats['max_dur'])}`"
    )
    print(
        f"- **Wait time (`pickup - request`, sec):** neg=`{stats['neg_wait']:,}` ({pct(stats['neg_wait'], total_rows)}), "
        f"zero=`{stats['zero_wait']:,}`, over 2h=`{stats['wait_over_2h']:,}` | "
        f"min=`{fmt_num(stats['min_wait'])}`, p01=`{fmt_num(wp[0])}`, p05=`{fmt_num(wp[1])}`, "
        f"p50=`{fmt_num(wp[2])}`, p95=`{fmt_num(wp[3])}`, p99=`{fmt_num(wp[4])}`, "
        f"p99.9=`{fmt_num(wp[5])}`, max=`{fmt_num(stats['max_wait'])}`"
    )
    print(
        f"- **Negative wait magnitude (`wait < 0` only):** "
        f"p05=`{fmt_num(nwp[0])}s`, p50=`{fmt_num(nwp[1])}s`, p95=`{fmt_num(nwp[2])}s`\n"
    )

    # 2. Platform Breakdown (Uber vs Lyft)
    print("### 2. Platform & Base Breakdown (`hvfhs_license_num`)")
    print(
        f"- **`dispatching_base_num`:** distinct=`{stats['distinct_disp']:,}`, null/blank=`{stats['null_or_blank_disp']:,}` | "
        f"**`originating_base_num`:** distinct=`{stats['distinct_orig']:,}`, nulls=`{stats['null_orig']:,}` ({pct(stats['null_orig'], total_rows)}), blank=`{stats['blank_orig']:,}`\n"
    )
    print("| License | Platform | Rows | Share | Null On-Scene | Null Orig Base | Neg Wait | Neg Fare | Zero Fare | Neg Driver Pay | Shared Req (Y) | Access-a-Ride (Y) |")
    print("| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for r in platform_rows:
        code = r["hvfhs_license_num"]
        name = LICENSE_LABELS.get(code, "Other")
        rcnt = r["rows"]
        print(
            f"| `{code}` | {name} | {rcnt:,} | {pct(rcnt, total_rows)} | "
            f"{r['null_on_scene']:,} ({pct(r['null_on_scene'], rcnt)}) | "
            f"{r['null_orig']:,} ({pct(r['null_orig'], rcnt)}) | "
            f"{r['neg_wait']:,} | {r['neg_fare']:,} | {r['zero_fare']:,} | "
            f"{r['neg_dpay']:,} | {r['shared_req']:,} | {r['aar_y']:,} |"
        )
    print()

    # 3. Locations
    print("### 3. Location Columns")
    print(f"- **`PULocationID`:** range `{stats['min_pu_loc']}`..`{stats['max_pu_loc']}`, nulls=`{stats['null_pu_loc']:,}`, `264 (Unknown)`=`{stats['pu_264']:,}`, `265 (Outside NYC)`=`{stats['pu_265']:,}`")
    print(f"- **`DOLocationID`:** range `{stats['min_do_loc']}`..`{stats['max_do_loc']}`, nulls=`{stats['null_do_loc']:,}`, `264 (Unknown)`=`{stats['do_264']:,}`, `265 (Outside NYC)`=`{stats['do_265']:,}`")
    print(f"- **Complete NYC OD pairs (`1..263` both):** `{stats['both_nyc_loc']:,}` ({pct(stats['both_nyc_loc'], total_rows)})\n")

    # 4. Distance, Reported Time & Money Columns
    print("### 4. Distance, Time & Money Columns (Distribution & Extremes)\n")
    print("| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for label, actual in present_nums:
        if not actual:
            print(f"| `{label}` | *(not in file)* | — | — | — | — | — | — | — | — |")
            continue
        p = stats[f"{label}__pcts"]
        p = p if (p is not None and len(p) == 4) else [None, None, None, None]
        print(
            f"| `{actual}` | {stats[f'{label}__nulls']:,} | {stats[f'{label}__neg']:,} | "
            f"{stats[f'{label}__zero']:,} | {fmt_num(stats[f'{label}__min'])} | "
            f"{fmt_num(p[0])} | {fmt_num(p[1])} | {fmt_num(p[2])} | {fmt_num(p[3])} | "
            f"{fmt_num(stats[f'{label}__max'])} |"
        )
    print()

    # 5. Boolean Flag Columns
    print("### 5. Y/N Flag Columns\n")
    print("| Flag Column | `Y` | `N` | `NULL` | Blank / Space | Other |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: |")
    for flag in FLAG_COLS:
        y_cnt = stats[f"{flag}__Y"]
        n_cnt = stats[f"{flag}__N"]
        null_cnt = stats[f"{flag}__NULL"]
        blank_cnt = stats[f"{flag}__BLANK"]
        other_cnt = stats[f"{flag}__OTHER"]
        print(
            f"| `{flag}` | {y_cnt:,} ({pct(y_cnt, total_rows)}) | "
            f"{n_cnt:,} ({pct(n_cnt, total_rows)}) | "
            f"{null_cnt:,} | {blank_cnt:,} | {other_cnt:,} |"
        )
    print("\n---\n")


def main():
    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    spark = get_spark_session("hvfhv_column_profiler")
    print("# HVFHV (Uber & Lyft) — Column-by-Column Deep Profile\n")
    try:
        for ym in PILOT_MONTHS:
            print(f"Profiling HVFHV {ym}...", file=sys.stderr)
            profile_hvfhv_month(spark, bucket, ym)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
