import argparse
import os
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


CBD_LAUNCH_DATE = "2025-01-05"


def load_silver(spark, bucket: str, table: str, months: list[str] | None) -> DataFrame:
    """Load one Silver Delta table, optionally filtered to specific YYYY-MM months."""
    df = spark.read.format("delta").load(f"s3a://{bucket}/silver/{table}")
    if months:
        df = df.filter(F.col("year_month").isin(months))
    return df


def profile_taxi_payment_types(df: DataFrame, label: str) -> None:
    """1. Profile payment_type distribution (especially 0 = Flex Fare) for 2024 vs 2025."""
    print(f"\n================ 1. {label}: PAYMENT_TYPE BREAKDOWN (2024 vs 2025) ================")
    pre_tip = F.col("total_amount") - F.col("tip_amount")

    summary = (
        df.withColumn("yr", F.year("pickup_date"))
        .groupBy("yr", "payment_type")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.when(F.col("ratecode_id").isNull(), 1).otherwise(0)).alias("null_ratecode"),
            F.sum(F.when(F.col("congestion_surcharge").isNull(), 1).otherwise(0)).alias("null_cong"),
            F.sum(F.when(F.col("fare_amount") <= 0, 1).otherwise(0)).alias("nonpos_fare"),
            F.sum(F.when(pre_tip <= 0, 1).otherwise(0)).alias("nonpos_pre_tip"),
            F.sum(F.when(F.col("tip_amount") > 0, 1).otherwise(0)).alias("pos_tip_rows"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg(pre_tip), 2).alias("avg_pre_tip"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
        )
    )

    yr_totals = df.groupBy(F.year("pickup_date").alias("yr")).agg(F.count("*").alias("yr_rows"))
    out = (
        summary.join(yr_totals, on="yr")
        .withColumn("share_pct", F.round(F.col("rows") * 100.0 / F.col("yr_rows"), 2))
        .select(
            "yr", "payment_type", "rows", "share_pct", "null_ratecode", "null_cong",
            "nonpos_fare", "nonpos_pre_tip", "pos_tip_rows", "avg_fare", "avg_pre_tip", "avg_tip"
        )
        .orderBy("yr", F.col("rows").desc())
    )
    out.show(30, truncate=False)


def profile_cbd_launch(df: DataFrame, label: str) -> None:
    """2. Profile cbd_congestion_fee across 2024, Jan 1-4 2025 (pre-launch), and Jan 5+ 2025."""
    print(f"\n================ 2. {label}: CBD CONGESTION FEE (JAN 5, 2025 LAUNCH) ================")
    window = (
        F.when(F.col("pickup_date") < F.lit("2025-01-01"), F.lit("1_2024_Pre_Col"))
        .when(F.col("pickup_date") < F.lit(CBD_LAUNCH_DATE), F.lit("2_2025_Jan01_04_PreLaunch"))
        .otherwise(F.lit("3_2025_Jan05_Plus_PostLaunch"))
    )

    (
        df.withColumn("cbd_window", window)
        .groupBy("cbd_window")
        .agg(
            F.count("*").alias("rows"),
            F.sum(F.when(F.col("cbd_congestion_fee").isNull(), 1).otherwise(0)).alias("null_cbd"),
            F.sum(F.when(F.col("cbd_congestion_fee") == 0, 1).otherwise(0)).alias("zero_cbd"),
            F.sum(F.when(F.col("cbd_congestion_fee") > 0, 1).otherwise(0)).alias("pos_cbd"),
            F.sum(F.when(F.col("cbd_congestion_fee") < 0, 1).otherwise(0)).alias("neg_cbd"),
            F.round(
                F.sum(F.when(F.col("cbd_congestion_fee") > 0, 1).otherwise(0)) * 100.0 / F.count("*"), 2
            ).alias("pos_pct"),
            F.round(
                F.avg(F.when(F.col("cbd_congestion_fee") > 0, F.col("cbd_congestion_fee"))), 2
            ).alias("avg_pos_cbd"),
            F.round(
                F.sum(F.when(F.col("cbd_congestion_fee") > 0, F.col("cbd_congestion_fee")).otherwise(0.0)), 2
            ).alias("sum_pos_cbd_usd"),
        )
        .orderBy("cbd_window")
        .show(10, truncate=False)
    )

    print(f"--> Top 5 distinct positive cbd_congestion_fee values for {label} (Jan 5, 2025+):")
    (
        df.filter((F.col("pickup_date") >= F.lit(CBD_LAUNCH_DATE)) & (F.col("cbd_congestion_fee") > 0))
        .groupBy("cbd_congestion_fee")
        .count()
        .orderBy(F.col("count").desc())
        .show(5, truncate=False)
    )


def profile_taxi_receipt_gap(df: DataFrame, label: str, has_airport_fee: bool) -> None:
    """3. Check if summing Taxi component fees still differs from (total_amount - tip_amount)."""
    print(f"\n================ 3. {label}: RECEIPT COMPONENT GAP (2024 vs 2025) ================")
    airport_col = F.coalesce(F.col("airport_fee"), F.lit(0.0)) if has_airport_fee else F.lit(0.0)
    pre_tip = F.col("total_amount") - F.col("tip_amount")
    comp_sum = (
        F.coalesce(F.col("fare_amount"), F.lit(0.0))
        + F.coalesce(F.col("extra"), F.lit(0.0))
        + F.coalesce(F.col("mta_tax"), F.lit(0.0))
        + F.coalesce(F.col("tolls_amount"), F.lit(0.0))
        + F.coalesce(F.col("improvement_surcharge"), F.lit(0.0))
        + F.coalesce(F.col("congestion_surcharge"), F.lit(0.0))
        + airport_col
        + F.coalesce(F.col("cbd_congestion_fee"), F.lit(0.0))
    )

    paid = (
        df.filter(
            F.col("payment_type").isin(0, 1, 2)
            & F.col("fare_amount").isNotNull()
            & F.col("total_amount").isNotNull()
            & F.col("tip_amount").isNotNull()
            & (F.col("fare_amount") > 0)
            & (pre_tip > 0)
        )
        .withColumn("yr", F.year("pickup_date"))
        .withColumn(
            "pay_bucket",
            F.when(F.col("payment_type") == 0, F.lit("0_FlexFare")).otherwise(F.lit("1_2_CardCash")),
        )
        .withColumn("gap", F.round(comp_sum - pre_tip, 2))
    )

    (
        paid.groupBy("yr", "pay_bucket")
        .agg(
            F.count("*").alias("valid_paid_rows"),
            F.sum(F.when(F.abs(F.col("gap")) > 0.005, 1).otherwise(0)).alias("gap_rows"),
            F.round(
                F.sum(F.when(F.abs(F.col("gap")) > 0.005, 1).otherwise(0)) * 100.0 / F.count("*"), 2
            ).alias("gap_pct"),
        )
        .orderBy("yr", "pay_bucket")
        .show(10, truncate=False)
    )

    print(f"--> Top 5 non-zero (component_sum - pre_tip) gaps for {label}:")
    (
        paid.filter(F.abs(F.col("gap")) > 0.005)
        .groupBy("pay_bucket", "gap")
        .count()
        .orderBy(F.col("count").desc())
        .show(5, truncate=False)
    )


def profile_invalid_metrics(df: DataFrame, label: str, is_hvfhv: bool) -> None:
    """4. Audit missing/negative money, fractional cents, invalid distance/duration, and driver_pay."""
    print(f"\n================ 4. {label}: INVALID AMOUNTS, DISTANCE & DURATION ================")
    dur_sec = F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")

    if is_hvfhv:
        req_null = (
            F.col("fare_amount").isNull()
            | F.col("tolls_amount").isNull()
            | F.col("bcf_amount").isNull()
            | F.col("sales_tax").isNull()
            | F.col("congestion_surcharge").isNull()
            | F.col("airport_fee").isNull()
            | F.col("tip_amount").isNull()
        )
        cbd_term = F.when(
            F.col("pickup_date") >= F.lit(CBD_LAUNCH_DATE),
            F.coalesce(F.col("cbd_congestion_fee"), F.lit(0.0)),
        ).otherwise(F.lit(0.0))
        pre_tip = (
            F.col("fare_amount")
            + F.col("tolls_amount")
            + F.col("bcf_amount")
            + F.col("sales_tax")
            + F.col("congestion_surcharge")
            + F.col("airport_fee")
            + cbd_term
        )
    else:
        req_null = (
            F.col("fare_amount").isNull()
            | F.col("total_amount").isNull()
            | F.col("tip_amount").isNull()
        )
        pre_tip = F.col("total_amount") - F.col("tip_amount")

    frac_cent = F.abs(pre_tip * 100.0 - F.round(pre_tip * 100.0)) > 0.001

    aggs = [
        F.count("*").alias("total_rows"),
        F.sum(F.when(req_null, 1).otherwise(0)).alias("null_req_money"),
        F.sum(F.when(F.col("fare_amount") <= 0, 1).otherwise(0)).alias("nonpos_fare"),
        F.sum(F.when(pre_tip <= 0, 1).otherwise(0)).alias("nonpos_pre_tip"),
        F.sum(F.when(F.col("tip_amount") < 0, 1).otherwise(0)).alias("neg_tip"),
        F.sum(F.when(frac_cent, 1).otherwise(0)).alias("frac_cent_pre_tip"),
        F.sum(
            F.when(
                F.col("trip_distance_miles").isNull()
                | (F.col("trip_distance_miles") <= 0)
                | (F.col("trip_distance_miles") > 200),
                1,
            ).otherwise(0)
        ).alias("bad_dist"),
        F.sum(
            F.when(dur_sec.isNull() | (dur_sec <= 0) | (dur_sec > 21600), 1).otherwise(0)
        ).alias("bad_dur"),
    ]

    if is_hvfhv:
        aggs.extend([
            F.sum(F.when(F.col("driver_pay").isNull(), 1).otherwise(0)).alias("null_pay"),
            F.sum(F.when(F.col("driver_pay") < 0, 1).otherwise(0)).alias("neg_pay"),
            F.sum(F.when(F.col("driver_pay") == 0, 1).otherwise(0)).alias("zero_pay"),
            F.sum(
                F.when(
                    (F.col("bcf_amount") < 0)
                    | (F.col("sales_tax") < 0)
                    | (F.col("tolls_amount") < 0)
                    | (F.col("congestion_surcharge") < 0)
                    | (F.col("airport_fee") < 0),
                    1,
                ).otherwise(0)
            ).alias("neg_fee_comp"),
        ])

    (
        df.withColumn("yr", F.year("pickup_date"))
        .groupBy("yr")
        .agg(*aggs)
        .orderBy("yr")
        .show(10, truncate=False)
    )


def main():
    parser = argparse.ArgumentParser(description="Read-only Page 4 financial profiling on Silver.")
    parser.add_argument(
        "--months",
        nargs="+",
        help="Optional YYYY-MM subset for fast test (default: all loaded Silver months)",
    )
    args = parser.parse_args()

    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    spark = get_spark_session("profile_financial_silver")
    try:
        for table, label, has_airport, is_hvfhv in [
            ("yellow_trips", "YELLOW", True, False),
            ("green_trips", "GREEN", False, False),
            ("hvfhv_trips", "HVFHV", True, True),
        ]:
            df = load_silver(spark, bucket, table, args.months)
            if not is_hvfhv:
                profile_taxi_payment_types(df, label)
            profile_cbd_launch(df, label)
            if not is_hvfhv:
                profile_taxi_receipt_gap(df, label, has_airport_fee=has_airport)
            profile_invalid_metrics(df, label, is_hvfhv=is_hvfhv)
            spark.catalog.clearCache()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
