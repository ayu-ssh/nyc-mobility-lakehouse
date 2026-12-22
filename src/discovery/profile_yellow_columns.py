import os
import sys
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


PILOT_MONTHS = ["2024-12", "2025-01", "2026-01"]

CATEGORICAL_COLS = [
    "VendorID",
    "RatecodeID",
    "store_and_fwd_flag",
    "payment_type",
    "passenger_count",
]

NUMERIC_COLS = [
    "trip_distance",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "congestion_surcharge",
    "Airport_fee",
    "cbd_congestion_fee",
    "total_amount",
]


def find_col(df: DataFrame, name: str) -> str | None:
    """Case-insensitive column lookup (handles Airport_fee vs airport_fee)."""
    lower_map = {c.lower(): c for c in df.columns}
    return lower_map.get(name.lower())


def fmt_num(val) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, float):
        return f"{val:,.2f}"
    return f"{val:,}"


def profile_yellow_month(spark, bucket: str, ym: str) -> None:
    path = f"s3a://{bucket}/bronze/trips/vehicle_type=yellow/year_month={ym}/yellow_tripdata_{ym}.parquet"
    df = spark.read.parquet(path)
    total_rows = df.count()

    print(f"## Yellow Taxi — `{ym}` ({total_rows:,} rows, {len(df.columns)} columns)\n")

    # 1. Timestamps & Duration Percentiles
    pu_ts = F.col("tpep_pickup_datetime").cast("timestamp")
    do_ts = F.col("tpep_dropoff_datetime").cast("timestamp")
    dur_sec = F.unix_timestamp(do_ts) - F.unix_timestamp(pu_ts)

    ts_stats = df.agg(
        F.min(pu_ts).alias("min_pu"),
        F.max(pu_ts).alias("max_pu"),
        F.min(do_ts).alias("min_do"),
        F.max(do_ts).alias("max_do"),
        F.sum(F.when(pu_ts.isNull(), 1).otherwise(0)).alias("null_pu"),
        F.sum(F.when(do_ts.isNull(), 1).otherwise(0)).alias("null_do"),
        F.sum(F.when(F.date_format(pu_ts, "yyyy-MM") != ym, 1).otherwise(0)).alias("outside_month"),
        F.min(dur_sec).alias("min_dur"),
        F.percentile_approx(dur_sec, [0.01, 0.05, 0.5, 0.95, 0.99, 0.999], 10000).alias("dur_pcts"),
        F.max(dur_sec).alias("max_dur"),
    ).collect()[0]

    pcts = ts_stats["dur_pcts"] or [None] * 6
    print("### 1. Timestamps & Trip Duration (seconds)")
    print(f"- **Pickup range:** `{ts_stats['min_pu']}` to `{ts_stats['max_pu']}` (nulls: `{ts_stats['null_pu']:,}`, outside `{ym}`: `{ts_stats['outside_month']:,}`)")
    print(f"- **Dropoff range:** `{ts_stats['min_do']}` to `{ts_stats['max_do']}` (nulls: `{ts_stats['null_do']:,}`)")
    print(
        f"- **Duration (sec):** min=`{fmt_num(ts_stats['min_dur'])}`, "
        f"p01=`{fmt_num(pcts[0])}`, p05=`{fmt_num(pcts[1])}`, p50=`{fmt_num(pcts[2])}`, "
        f"p95=`{fmt_num(pcts[3])}`, p99=`{fmt_num(pcts[4])}`, p99.9=`{fmt_num(pcts[5])}`, "
        f"max=`{fmt_num(ts_stats['max_dur'])}`\n"
    )

    # Extra diagnostic: Inspect rows where duration <= 0s (especially 2026-01's 45k spike!)
    bad_dur_df = df.withColumn("dur_sec", dur_sec).filter(F.col("dur_sec") <= 0)
    bad_dur_count = bad_dur_df.count()
    if bad_dur_count > 0:
        print(f"#### Diagnostic: Breakdown of `duration <= 0s` ({bad_dur_count:,} rows)")
        print("| VendorID | payment_type | Count | Min Dur (s) | Max Dur (s) | Avg Distance | Avg Total ($) |")
        print("| :--- | :--- | ---: | ---: | ---: | ---: | ---: |")
        breakdown = (
            bad_dur_df.groupBy("VendorID", "payment_type")
            .agg(
                F.count("*").alias("cnt"),
                F.min("dur_sec").alias("min_d"),
                F.max("dur_sec").alias("max_d"),
                F.avg("trip_distance").alias("avg_dist"),
                F.avg("total_amount").alias("avg_tot"),
            )
            .orderBy(F.desc("cnt"))
            .limit(10)
            .collect()
        )
        for r in breakdown:
            print(
                f"| `{r['VendorID']}` | `{r['payment_type']}` | {r['cnt']:,} | "
                f"{fmt_num(r['min_d'])} | {fmt_num(r['max_d'])} | "
                f"{fmt_num(r['avg_dist'])} | {fmt_num(r['avg_tot'])} |"
            )
        print()

    # 2. Categorical / Code Columns (Distinct values & counts)
    print("### 2. Categorical & Code Columns (Distinct Values)")
    for col_name in CATEGORICAL_COLS:
        actual = find_col(df, col_name)
        if not actual:
            continue
        rows = (
            df.groupBy(actual)
            .count()
            .orderBy(F.desc("count"))
            .limit(15)
            .collect()
        )
        pairs = ", ".join(
            f"`{r[actual]}`: {r['count']:,} ({(r['count']/total_rows)*100:.2f}%)"
            for r in rows
        )
        print(f"- **`{actual}`:** {pairs}")
    print()

    # 3. Location Columns
    loc_stats = df.agg(
        F.min("PULocationID").alias("min_pu"),
        F.max("PULocationID").alias("max_pu"),
        F.sum(F.when(F.col("PULocationID").isNull(), 1).otherwise(0)).alias("null_pu"),
        F.sum(F.when(F.col("PULocationID") == 264, 1).otherwise(0)).alias("pu_264"),
        F.sum(F.when(F.col("PULocationID") == 265, 1).otherwise(0)).alias("pu_265"),
        F.min("DOLocationID").alias("min_do"),
        F.max("DOLocationID").alias("max_do"),
        F.sum(F.when(F.col("DOLocationID").isNull(), 1).otherwise(0)).alias("null_do"),
        F.sum(F.when(F.col("DOLocationID") == 264, 1).otherwise(0)).alias("do_264"),
        F.sum(F.when(F.col("DOLocationID") == 265, 1).otherwise(0)).alias("do_265"),
    ).collect()[0]

    print("### 3. Location Columns")
    print(f"- **`PULocationID`:** range `{loc_stats['min_pu']}`..`{loc_stats['max_pu']}`, nulls=`{loc_stats['null_pu']:,}`, `264 (Unknown)`=`{loc_stats['pu_264']:,}`, `265 (Outside NYC)`=`{loc_stats['pu_265']:,}`")
    print(f"- **`DOLocationID`:** range `{loc_stats['min_do']}`..`{loc_stats['max_do']}`, nulls=`{loc_stats['null_do']:,}`, `264 (Unknown)`=`{loc_stats['do_264']:,}`, `265 (Outside NYC)`=`{loc_stats['do_265']:,}`\n")

    # 4. Numeric, Distance & Money Columns (Single Spark pass!)
    print("### 4. Distance & Money Columns (Distribution & Extremes)\n")
    print("| Column | Nulls | Neg (<0) | Zero (=0) | Min | p01 | p50 | p99 | p99.9 | Max |")
    print("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")

    present_nums = [(c, find_col(df, c)) for c in NUMERIC_COLS]
    aggs = []
    for label, actual in present_nums:
        if not actual:
            continue
        col = F.col(actual).cast("double")
        aggs.extend([
            F.sum(F.when(col.isNull(), 1).otherwise(0)).alias(f"{label}__nulls"),
            F.sum(F.when(col < 0, 1).otherwise(0)).alias(f"{label}__neg"),
            F.sum(F.when(col == 0, 1).otherwise(0)).alias(f"{label}__zero"),
            F.min(col).alias(f"{label}__min"),
            F.percentile_approx(col, [0.01, 0.5, 0.99, 0.999], 10000).alias(f"{label}__pcts"),
            F.max(col).alias(f"{label}__max"),
        ])

    num_row = df.agg(*aggs).collect()[0].asDict()

    for label, actual in present_nums:
        if not actual:
            print(f"| `{label}` | *(not in file)* | — | — | — | — | — | — | — | — |")
            continue
        p = num_row[f"{label}__pcts"] or [None] * 4
        print(
            f"| `{actual}` | {num_row[f'{label}__nulls']:,} | {num_row[f'{label}__neg']:,} | "
            f"{num_row[f'{label}__zero']:,} | {fmt_num(num_row[f'{label}__min'])} | "
            f"{fmt_num(p[0])} | {fmt_num(p[1])} | {fmt_num(p[2])} | {fmt_num(p[3])} | "
            f"{fmt_num(num_row[f'{label}__max'])} |"
        )
    print()

    # 5. Flex Fare (payment_type = 0) Null Check
    flex_df = df.filter(F.col("payment_type") == 0)
    flex_count = flex_df.count()
    if flex_count > 0:
        flex_nulls = flex_df.agg(
            F.sum(F.when(F.col("passenger_count").isNull(), 1).otherwise(0)).alias("pax_null"),
            F.sum(F.when(F.col("RatecodeID").isNull(), 1).otherwise(0)).alias("rate_null"),
            F.sum(F.when(F.col("store_and_fwd_flag").isNull(), 1).otherwise(0)).alias("saf_null"),
            F.sum(F.when(F.col("congestion_surcharge").isNull(), 1).otherwise(0)).alias("cong_null"),
            F.sum(F.when(F.col("tip_amount") == 0, 1).otherwise(0)).alias("tip_zero"),
        ).collect()[0]
        print(f"### 5. Flex Fare (`payment_type = 0`, {flex_count:,} rows) Pattern Check")
        print(
            f"- `passenger_count` NULL: `{flex_nulls['pax_null']:,}` | "
            f"`RatecodeID` NULL: `{flex_nulls['rate_null']:,}` | "
            f"`store_and_fwd_flag` NULL: `{flex_nulls['saf_null']:,}` | "
            f"`congestion_surcharge` NULL: `{flex_nulls['cong_null']:,}` | "
            f"`tip_amount == 0`: `{flex_nulls['tip_zero']:,}`\n"
        )

    print("---\n")


def main():
    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    spark = get_spark_session("yellow_column_profiler")
    print("# Yellow Taxi — Column-by-Column Deep Profile\n")
    try:
        for ym in PILOT_MONTHS:
            print(f"Profiling Yellow {ym}...", file=sys.stderr)
            profile_yellow_month(spark, bucket, ym)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
