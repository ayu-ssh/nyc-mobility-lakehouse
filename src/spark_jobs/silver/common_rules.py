import calendar
from datetime import datetime, timezone
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


QUARANTINE_SCHEMA = StructType([
    StructField("service_code", StringType(), False),
    StructField("year_month", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("rejection_reason", StringType(), False),
    StructField("raw_pickup_datetime", StringType(), True),
    StructField("raw_dropoff_datetime", StringType(), True),
    StructField("raw_payment_type", ShortType(), True),
    StructField("raw_total_amount", DoubleType(), True),
    StructField("ingested_at", TimestampType(), False),
])

FILE_CONTROL_SCHEMA = StructType([
    StructField("year_month", StringType(), False),
    StructField("service_code", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("source_rows", LongType(), False),
    StructField("bad_pickup_rows", LongType(), False),
    StructField("outside_month_rows", LongType(), False),
    StructField("void_rows", LongType(), False),
    StructField("eligible_rows", LongType(), False),
    StructField("negative_total_rows", LongType(), True),
    StructField("expected_days", IntegerType(), False),
    StructField("observed_days", IntegerType(), False),
    StructField("status", StringType(), False),
    StructField("processed_at", TimestampType(), False),
])


def expected_days_in_month(year_month: str) -> int:
    """Return exact calendar days for YYYY-MM (handles leap years like 2024-02 = 29)."""
    year, month = map(int, year_month.split("-"))
    return calendar.monthrange(year, month)[1]


def standardize_columns(
    raw_df: DataFrame,
    service_code: str,
    year_month: str,
    column_spec: list[tuple[str, str, str, bool]],
) -> DataFrame:
    """
    Map raw Parquet columns into standardized snake_case names and fixed Spark types.
    Each item in column_spec is: (raw_name, silver_name, spark_type, is_optional).
    """
    raw_lookup = {c.lower(): c for c in raw_df.columns}

    selected = [
        F.lit(service_code).cast("string").alias("service_code"),
        F.lit(year_month).cast("string").alias("year_month"),
    ]

    for raw_name, silver_name, target_type, is_optional in column_spec:
        actual_name = raw_lookup.get(raw_name.lower())
        if actual_name is not None:
            selected.append(F.col(actual_name).cast(target_type).alias(silver_name))
        elif is_optional:
            # Example: cbd_congestion_fee did not exist in 2024 files -> explicit NULL
            selected.append(F.lit(None).cast(target_type).alias(silver_name))
        else:
            raise ValueError(
                f"Required column '{raw_name}' is missing in {service_code} {year_month}."
            )

    df = raw_df.select(*selected)
    # Derive pickup_date directly from pickup_datetime (Spark session timezone is UTC)
    return df.withColumn("pickup_date", F.to_date(F.col("pickup_datetime")))


def apply_hard_quarantine_rules(
    df: DataFrame,
    year_month: str,
    has_payment_type: bool,
) -> DataFrame:
    """
    Tag each row with a single mutually exclusive rejection_reason (or NULL if eligible).
    Exact order:
      1. NULL_PICKUP   -> pickup_datetime IS NULL
      2. OUTSIDE_MONTH -> pickup_datetime not in the file's YYYY-MM
      3. VOIDED_TRIP   -> payment_type == 6 (Yellow & Green only; keeps NULL and 0)
    """
    reason = (
        F.when(F.col("pickup_datetime").isNull(), F.lit("NULL_PICKUP"))
        .when(
            F.date_format(F.col("pickup_datetime"), "yyyy-MM") != F.lit(year_month),
            F.lit("OUTSIDE_MONTH"),
        )
    )
    if has_payment_type:
        reason = reason.when(F.col("payment_type") == 6, F.lit("VOIDED_TRIP"))

    return df.withColumn("rejection_reason", reason.otherwise(F.lit(None).cast("string")))


def compute_audit_counts(
    classified_df: DataFrame,
    year_month: str,
    has_total_amount: bool,
) -> dict:
    """Compute all Page 1 accounting and coverage counts in one fast Spark pass."""
    is_eligible = F.col("rejection_reason").isNull()

    aggs = [
        F.count("*").cast("bigint").alias("source_rows"),
        F.sum(F.when(F.col("rejection_reason") == "NULL_PICKUP", 1).otherwise(0))
        .cast("bigint")
        .alias("bad_pickup_rows"),
        F.sum(F.when(F.col("rejection_reason") == "OUTSIDE_MONTH", 1).otherwise(0))
        .cast("bigint")
        .alias("outside_month_rows"),
        F.sum(F.when(F.col("rejection_reason") == "VOIDED_TRIP", 1).otherwise(0))
        .cast("bigint")
        .alias("void_rows"),
        F.sum(F.when(is_eligible, 1).otherwise(0))
        .cast("bigint")
        .alias("eligible_rows"),
        F.countDistinct(F.when(is_eligible, F.col("pickup_date")))
        .cast("int")
        .alias("observed_days"),
    ]

    if has_total_amount:
        aggs.append(
            F.sum(F.when(is_eligible & (F.col("total_amount") < 0), 1).otherwise(0))
            .cast("bigint")
            .alias("negative_total_rows")
        )
    else:
        aggs.append(F.lit(None).cast("bigint").alias("negative_total_rows"))

    row = classified_df.agg(*aggs).collect()[0].asDict()
    row["expected_days"] = expected_days_in_month(year_month)

    # Check exact row accounting equation + calendar completeness
    total_accounted = (
        row["bad_pickup_rows"]
        + row["outside_month_rows"]
        + row["void_rows"]
        + row["eligible_rows"]
    )
    if row["source_rows"] != total_accounted:
        row["status"] = "UNBALANCED"
    elif row["observed_days"] != row["expected_days"]:
        row["status"] = "DAY_GAP"
    else:
        row["status"] = "READY"

    return row


def write_silver_partition(df: DataFrame, table_path: str, year_month: str) -> None:
    """Idempotently overwrite exactly one year_month partition in a Delta table."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"year_month = '{year_month}'")
        .partitionBy("year_month")
        .save(table_path)
    )


def write_quarantine_partition(
    spark: SparkSession,
    classified_df: DataFrame,
    quarantine_path: str,
    service_code: str,
    year_month: str,
    source_file: str,
    quarantine_rows: int,
    has_payment_type: bool,
    has_total_amount: bool,
) -> None:
    """Write quarantined rows for one (year_month, service_code) without scanning if 0."""
    if quarantine_rows == 0:
        q_df = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)
    else:
        q_df = classified_df.filter(F.col("rejection_reason").isNotNull()).select(
            F.lit(service_code).cast("string").alias("service_code"),
            F.lit(year_month).cast("string").alias("year_month"),
            F.lit(source_file).cast("string").alias("source_file"),
            F.col("rejection_reason").cast("string"),
            F.col("pickup_datetime").cast("string").alias("raw_pickup_datetime"),
            F.col("dropoff_datetime").cast("string").alias("raw_dropoff_datetime"),
            (
                F.col("payment_type").cast("smallint")
                if has_payment_type
                else F.lit(None).cast("smallint")
            ).alias("raw_payment_type"),
            (
                F.col("total_amount").cast("double")
                if has_total_amount
                else F.lit(None).cast("double")
            ).alias("raw_total_amount"),
            F.current_timestamp().alias("ingested_at"),
        )

    predicate = f"year_month = '{year_month}' AND service_code = '{service_code}'"
    (
        q_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .partitionBy("year_month", "service_code")
        .save(quarantine_path)
    )


def write_file_control_row(
    spark: SparkSession,
    control_path: str,
    year_month: str,
    service_code: str,
    source_file: str,
    audit: dict,
) -> None:
    """Idempotently upsert one audit row per (year_month, service_code)."""
    row_df = spark.createDataFrame(
        [
            (
                year_month,
                service_code,
                source_file,
                int(audit["source_rows"]),
                int(audit["bad_pickup_rows"]),
                int(audit["outside_month_rows"]),
                int(audit["void_rows"]),
                int(audit["eligible_rows"]),
                None if audit["negative_total_rows"] is None else int(audit["negative_total_rows"]),
                int(audit["expected_days"]),
                int(audit["observed_days"]),
                audit["status"],
                datetime.now(timezone.utc),
            )
        ],
        schema=FILE_CONTROL_SCHEMA,
    )

    predicate = f"year_month = '{year_month}' AND service_code = '{service_code}'"
    (
        row_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", predicate)
        .save(control_path)
    )
