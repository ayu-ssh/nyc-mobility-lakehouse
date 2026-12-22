import os
import sys
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


PILOT_MONTHS = ["2024-12", "2025-01", "2026-01"]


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


def pct(part: int, total: int) -> str:
    if total == 0:
        return "0.00%"
    return f"{(part / total) * 100:.2f}%"


def profile_fhv_month(spark, bucket: str, ym: str) -> None:
    path = f"s3a://{bucket}/bronze/trips/vehicle_type=fhv/year_month={ym}/fhv_tripdata_{ym}.parquet"
    df = spark.read.parquet(path)
    total_rows = df.count()

    print(f"## Standard FHV — `{ym}` ({total_rows:,} rows, {len(df.columns)} columns)\n")

    schema_types = ", ".join(f"`{f.name}` ({f.dataType.simpleString()})" for f in df.schema)
    print(f"**Physical Schema:** {schema_types}\n")

    # Resolve exact column names safely
    pu_ts_col = find_col(df, "pickup_datetime")
    do_ts_col = find_col(df, "dropOff_datetime")
    pu_loc_col = find_col(df, "PUlocationID")
    do_loc_col = find_col(df, "DOlocationID")
    disp_col = find_col(df, "dispatching_base_num")
    affil_col = find_col(df, "Affiliated_base_number")
    sr_col = find_col(df, "SR_Flag")

    pu_ts = F.col(pu_ts_col).cast("timestamp")
    do_ts = F.col(do_ts_col).cast("timestamp")
    dur_sec = F.unix_timestamp(do_ts) - F.unix_timestamp(pu_ts)

    # 1. Timestamps & Duration Percentiles
    ts_stats = df.agg(
        F.min(pu_ts).alias("min_pu"),
        F.max(pu_ts).alias("max_pu"),
        F.min(do_ts).alias("min_do"),
        F.max(do_ts).alias("max_do"),
        F.sum(F.when(pu_ts.isNull(), 1).otherwise(0)).alias("null_pu"),
        F.sum(F.when(do_ts.isNull(), 1).otherwise(0)).alias("null_do"),
        F.sum(F.when(F.date_format(pu_ts, "yyyy-MM") != ym, 1).otherwise(0)).alias("outside_month"),
        F.sum(F.when(dur_sec <= 0, 1).otherwise(0)).alias("dur_le_0"),
        F.sum(F.when((dur_sec > 0) & (dur_sec < 60), 1).otherwise(0)).alias("dur_under_60s"),
        F.sum(F.when(dur_sec > 14400, 1).otherwise(0)).alias("dur_over_4h"),
        F.min(dur_sec).alias("min_dur"),
        F.percentile_approx(dur_sec, [0.01, 0.05, 0.5, 0.95, 0.99, 0.999], 10000).alias("dur_pcts"),
        F.max(dur_sec).alias("max_dur"),
    ).collect()[0]

    p = ts_stats["dur_pcts"] or [None] * 6
    print("### 1. Timestamps & Trip Duration (seconds)")
    print(f"- **Pickup range:** `{ts_stats['min_pu']}` to `{ts_stats['max_pu']}` (nulls: `{ts_stats['null_pu']:,}`, outside `{ym}`: `{ts_stats['outside_month']:,}`)")
    print(f"- **Dropoff range:** `{ts_stats['min_do']}` to `{ts_stats['max_do']}` (nulls: `{ts_stats['null_do']:,}`)")
    print(
        f"- **Duration flags:** zero/neg=`{ts_stats['dur_le_0']:,}` ({pct(ts_stats['dur_le_0'], total_rows)}), "
        f"1-59s=`{ts_stats['dur_under_60s']:,}` ({pct(ts_stats['dur_under_60s'], total_rows)}), "
        f"over 4h=`{ts_stats['dur_over_4h']:,}` ({pct(ts_stats['dur_over_4h'], total_rows)})"
    )
    print(
        f"- **Duration (sec):** min=`{fmt_num(ts_stats['min_dur'])}`, "
        f"p01=`{fmt_num(p[0])}`, p05=`{fmt_num(p[1])}`, p50=`{fmt_num(p[2])}`, "
        f"p95=`{fmt_num(p[3])}`, p99=`{fmt_num(p[4])}`, p99.9=`{fmt_num(p[5])}`, "
        f"max=`{fmt_num(ts_stats['max_dur'])}`\n"
    )

    # Diagnostic: Top bases causing duration <= 0s or > 4h
    extreme_dur = df.withColumn("dur_sec", dur_sec).filter(
        (F.col("dur_sec") <= 0) | (F.col("dur_sec") > 14400)
    )
    if extreme_dur.count() > 0:
        print("#### Diagnostic: Top Dispatching Bases with Extreme Durations (<=0s or >4h)")
        print("| dispatching_base_num | Count <=0s | Count >4h | Min Dur (s) | Max Dur (s) |")
        print("| :--- | ---: | ---: | ---: | ---: |")
        top_bad = (
            extreme_dur.groupBy(disp_col)
            .agg(
                F.sum(F.when(F.col("dur_sec") <= 0, 1).otherwise(0)).alias("cnt_le_0"),
                F.sum(F.when(F.col("dur_sec") > 14400, 1).otherwise(0)).alias("cnt_over_4h"),
                F.min("dur_sec").alias("min_d"),
                F.max("dur_sec").alias("max_d"),
            )
            .orderBy(F.desc(F.col("cnt_le_0") + F.col("cnt_over_4h")))
            .limit(8)
            .collect()
        )
        for r in top_bad:
            print(
                f"| `{r[disp_col]}` | {r['cnt_le_0']:,} | {r['cnt_over_4h']:,} | "
                f"{fmt_num(r['min_d'])} | {fmt_num(r['max_d'])} |"
            )
        print()

    # 2. Location Columns & 4-Way Completeness Matrix
    pu_loc = F.col(pu_loc_col).cast("int")
    do_loc = F.col(do_loc_col).cast("int")
    pu_valid_nyc = pu_loc.between(1, 263)
    do_valid_nyc = do_loc.between(1, 263)

    loc_stats = df.agg(
        F.min(pu_loc).alias("min_pu"),
        F.max(pu_loc).alias("max_pu"),
        F.sum(F.when(pu_loc.isNull(), 1).otherwise(0)).alias("null_pu"),
        F.sum(F.when(pu_loc == 264, 1).otherwise(0)).alias("pu_264"),
        F.sum(F.when(pu_loc == 265, 1).otherwise(0)).alias("pu_265"),
        F.min(do_loc).alias("min_do"),
        F.max(do_loc).alias("max_do"),
        F.sum(F.when(do_loc.isNull(), 1).otherwise(0)).alias("null_do"),
        F.sum(F.when(do_loc == 264, 1).otherwise(0)).alias("do_264"),
        F.sum(F.when(do_loc == 265, 1).otherwise(0)).alias("do_265"),
        # 4-way NYC zone (1..263) completeness matrix
        F.sum(F.when(pu_valid_nyc & do_valid_nyc, 1).otherwise(0)).alias("both_nyc"),
        F.sum(F.when(pu_valid_nyc & ~F.coalesce(do_valid_nyc, F.lit(False)), 1).otherwise(0)).alias("only_pu_nyc"),
        F.sum(F.when(~F.coalesce(pu_valid_nyc, F.lit(False)) & do_valid_nyc, 1).otherwise(0)).alias("only_do_nyc"),
        F.sum(F.when(~F.coalesce(pu_valid_nyc, F.lit(False)) & ~F.coalesce(do_valid_nyc, F.lit(False)), 1).otherwise(0)).alias("neither_nyc"),
    ).collect()[0]

    print("### 2. Location Columns & 4-Way Completeness Matrix")
    print(f"- **`{pu_loc_col}`:** range `{loc_stats['min_pu']}`..`{loc_stats['max_pu']}`, nulls=`{loc_stats['null_pu']:,}` ({pct(loc_stats['null_pu'], total_rows)}), `264`=`{loc_stats['pu_264']:,}`, `265`=`{loc_stats['pu_265']:,}`")
    print(f"- **`{do_loc_col}`:** range `{loc_stats['min_do']}`..`{loc_stats['max_do']}`, nulls=`{loc_stats['null_do']:,}` ({pct(loc_stats['null_do'], total_rows)}), `264`=`{loc_stats['do_264']:,}`, `265`=`{loc_stats['do_265']:,}`")
    print(f"- **Both PU & DO valid NYC (1..263):** `{loc_stats['both_nyc']:,}` ({pct(loc_stats['both_nyc'], total_rows)})")
    print(f"- **Only PU valid NYC (1..263):** `{loc_stats['only_pu_nyc']:,}` ({pct(loc_stats['only_pu_nyc'], total_rows)})")
    print(f"- **Only DO valid NYC (1..263):** `{loc_stats['only_do_nyc']:,}` ({pct(loc_stats['only_do_nyc'], total_rows)})")
    print(f"- **Neither PU nor DO valid NYC:** `{loc_stats['neither_nyc']:,}` ({pct(loc_stats['neither_nyc'], total_rows)})\n")

    # 3. SR_Flag Distinct Values
    print(f"### 3. `{sr_col}` Distinct Values")
    sr_rows = df.groupBy(sr_col).count().orderBy(F.desc("count")).limit(10).collect()
    sr_str = ", ".join(f"`{r[sr_col]}`: {r['count']:,} ({pct(r['count'], total_rows)})" for r in sr_rows)
    print(f"- {sr_str}\n")

    # 4. Base License Numbers (dispatching_base_num & Affiliated_base_number)
    disp = F.col(disp_col)
    affil = F.col(affil_col)
    disp_clean = F.upper(F.trim(disp))
    affil_clean = F.upper(F.trim(affil))

    base_stats = df.agg(
        F.countDistinct(disp_clean).alias("distinct_disp"),
        F.sum(F.when(disp.isNull(), 1).otherwise(0)).alias("null_disp"),
        F.sum(F.when(disp.isNotNull() & (F.trim(disp) == ""), 1).otherwise(0)).alias("blank_disp"),
        F.sum(F.when(disp.isNotNull() & (disp != disp_clean), 1).otherwise(0)).alias("messy_case_or_ws_disp"),
        F.countDistinct(affil_clean).alias("distinct_affil"),
        F.sum(F.when(affil.isNull(), 1).otherwise(0)).alias("null_affil"),
        F.sum(F.when(affil.isNotNull() & (F.trim(affil) == ""), 1).otherwise(0)).alias("blank_affil"),
        F.sum(F.when(affil.isNotNull() & (affil != affil_clean), 1).otherwise(0)).alias("messy_case_or_ws_affil"),
        F.sum(F.when(disp_clean == affil_clean, 1).otherwise(0)).alias("same_disp_and_affil"),
    ).collect()[0]

    print("### 4. Base License Numbers")
    print(
        f"- **`{disp_col}`:** distinct=`{base_stats['distinct_disp']:,}`, "
        f"nulls=`{base_stats['null_disp']:,}` ({pct(base_stats['null_disp'], total_rows)}), "
        f"blank=`{base_stats['blank_disp']:,}`, lowercase/whitespace=`{base_stats['messy_case_or_ws_disp']:,}`"
    )
    print(
        f"- **`{affil_col}`:** distinct=`{base_stats['distinct_affil']:,}`, "
        f"nulls=`{base_stats['null_affil']:,}` ({pct(base_stats['null_affil'], total_rows)}), "
        f"blank=`{base_stats['blank_affil']:,}`, lowercase/whitespace=`{base_stats['messy_case_or_ws_affil']:,}`"
    )
    print(
        f"- **Dispatching == Affiliated:** `{base_stats['same_disp_and_affil']:,}` "
        f"({pct(base_stats['same_disp_and_affil'], total_rows)})\n"
    )

    top_bases = (
        df.groupBy(disp_clean.alias("base"))
        .count()
        .orderBy(F.desc("count"))
        .limit(8)
        .collect()
    )
    top_str = ", ".join(f"`{r['base']}`: {r['count']:,} ({pct(r['count'], total_rows)})" for r in top_bases)
    print(f"- **Top 8 Dispatching Bases:** {top_str}\n")
    print("---\n")


def main():
    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    spark = get_spark_session("fhv_column_profiler")
    print("# Standard FHV — Column-by-Column Deep Profile\n")
    try:
        for ym in PILOT_MONTHS:
            print(f"Profiling FHV {ym}...", file=sys.stderr)
            profile_fhv_month(spark, bucket, ym)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
