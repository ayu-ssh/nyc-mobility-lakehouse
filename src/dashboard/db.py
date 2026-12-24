"""Reusable PostgreSQL query layer for the live Streamlit dashboards."""

from __future__ import annotations

import datetime as dt
import os
from pathlib import Path

import pandas as pd
import psycopg2
import streamlit as st
from dotenv import load_dotenv


# Load project .env when running locally from VS Code / host shell
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(_PROJECT_ROOT / ".env", override=False)


def get_pg_connection():
    """Connect to the analytics PostgreSQL database (nyc_mobility)."""
    return psycopg2.connect(
        host=os.getenv("ANALYTICS_PG_HOST", "localhost"),
        port=int(os.getenv("ANALYTICS_PG_PORT", "5432")),
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user=os.getenv("ANALYTICS_PG_USER", os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv("ANALYTICS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "airflow")),
    )


def _run_query(sql: str, params: tuple | None = None) -> pd.DataFrame:
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


@st.cache_data(ttl=60)
def fetch_services() -> pd.DataFrame:
    return _run_query(
        """
        SELECT service_code, service_name, service_group, display_order
        FROM gold.dim_service
        ORDER BY display_order;
        """
    )


@st.cache_data(ttl=60)
def fetch_market_coverage() -> pd.DataFrame:
    return _run_query(
        """
        SELECT
            source_month, service_code, source_file,
            source_rows, bad_pickup_rows, outside_month_rows,
            void_rows, eligible_rows, negative_total_rows,
            expected_days, observed_days, status, processed_at
        FROM gold.market_coverage
        ORDER BY source_month, service_code;
        """
    )


@st.cache_data(ttl=60)
def fetch_released_bounds() -> tuple[dt.date | None, dt.date | None]:
    df = _run_query(
        "SELECT MIN(pickup_date) AS min_d, MAX(pickup_date) AS max_d FROM gold.fact_market_daily;"
    )
    if df.empty or pd.isna(df.loc[0, "min_d"]):
        return None, None
    return df.loc[0, "min_d"], df.loc[0, "max_d"]


@st.cache_data(ttl=60)
def fetch_market_period(p_start: dt.date, p_end: dt.date) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.market_period(%s, %s);",
        (p_start, p_end),
    )


@st.cache_data(ttl=60)
def fetch_market_compare(
    p_curr_start: dt.date,
    p_curr_end: dt.date,
    p_base_start: dt.date | None = None,
    p_base_end: dt.date | None = None,
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.market_compare(%s, %s, %s, %s);",
        (p_curr_start, p_curr_end, p_base_start, p_base_end),
    )


@st.cache_data(ttl=60)
def fetch_market_history(grain: str, p_start: dt.date, p_end: dt.date) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.market_history(%s, %s, %s);",
        (grain, p_start, p_end),
    )


# ---------------------------------------------------------------------------
# Page 2: Geographical Landscape Queries (nyc_mobility.gold.*)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=60)
def fetch_dim_location() -> pd.DataFrame:
    return _run_query(
        """
        SELECT
            location_key, tlc_location_id, borough, zone_name,
            service_zone, geo_status, airport_code, is_nyc
        FROM gold.dim_location
        ORDER BY location_key;
        """
    )


@st.cache_data(ttl=60)
def fetch_geo_coverage() -> pd.DataFrame:
    return _run_query(
        """
        SELECT
            source_month, month_start, service_code,
            eligible_rows, both_valid_rows, pickup_only_rows,
            dropoff_only_rows, neither_valid_rows,
            unmapped_pickup_rows, unmapped_dropoff_rows,
            lookup_version, status, failure_reason, processed_at
        FROM gold.geo_coverage
        ORDER BY source_month, service_code;
        """
    )


@st.cache_data(ttl=60)
def fetch_geo_summary(
    p_start: dt.date,
    p_end: dt.date,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.geo_summary(%s, %s, %s::text[]);",
        (p_start, p_end, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_geo_endpoint_activity(
    p_start: dt.date,
    p_end: dt.date,
    endpoint: str,
    level: str,
    borough: str | None,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.geo_endpoint_activity(%s, %s, %s, %s, %s, %s::text[]);",
        (p_start, p_end, endpoint, level, borough, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_geo_service_flow(
    p_start: dt.date,
    p_end: dt.date,
    endpoint: str,
    borough: str | None,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.geo_service_flow(%s, %s, %s, %s, %s::text[]);",
        (p_start, p_end, endpoint, borough, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_geo_borough_od(
    p_start: dt.date,
    p_end: dt.date,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.geo_borough_od(%s, %s, %s::text[]);",
        (p_start, p_end, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_geo_balance(
    p_start: dt.date,
    p_end: dt.date,
    level: str,
    borough: str | None,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.geo_balance(%s, %s, %s, %s, %s::text[]);",
        (p_start, p_end, level, borough, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_corridor_top_zones(
    p_start: dt.date,
    p_end: dt.date,
    origin_borough: str,
    dest_borough: str,
    services: tuple[str, ...],
    limit: int = 10,
) -> pd.DataFrame:
    return _run_query(
        """
        WITH months AS (
            SELECT DISTINCT month_start
            FROM gold.dim_date
            WHERE pickup_date BETWEEN %s AND %s
        )
        SELECT
            f.pickup_key,
            p.zone_name AS origin_zone,
            f.dropoff_key,
            d.zone_name AS dest_zone,
            SUM(f.recorded_trips)::BIGINT AS recorded_trips
        FROM gold.fact_geo_monthly f
        JOIN gold.dim_location p ON p.location_key = f.pickup_key
        JOIN gold.dim_location d ON d.location_key = f.dropoff_key
        WHERE f.month_start IN (SELECT month_start FROM months)
          AND f.service_code = ANY(%s::text[])
          AND p.is_nyc = TRUE
          AND d.is_nyc = TRUE
          AND p.borough = %s
          AND d.borough = %s
        GROUP BY f.pickup_key, p.zone_name, f.dropoff_key, d.zone_name
        ORDER BY recorded_trips DESC
        LIMIT %s;
        """,
        (p_start, p_end, list(services), origin_borough, dest_borough, limit),
    )


@st.cache_data(ttl=60)
def fetch_airport_activity(
    p_start: dt.date,
    p_end: dt.date,
    endpoint: str,
    services: tuple[str, ...],
) -> pd.DataFrame:
    key_col = "dropoff_key" if endpoint.lower() == "dropoff" else "pickup_key"
    return _run_query(
        f"""
        WITH months AS (
            SELECT DISTINCT month_start
            FROM gold.dim_date
            WHERE pickup_date BETWEEN %s AND %s
        )
        SELECT
            f.{key_col} AS location_key,
            SUM(f.recorded_trips)::BIGINT AS recorded_trips
        FROM gold.fact_geo_monthly f
        WHERE f.month_start IN (SELECT month_start FROM months)
          AND f.service_code = ANY(%s::text[])
          AND f.{key_col} IN (1, 132, 138)
        GROUP BY f.{key_col};
        """,
        (p_start, p_end, list(services)),
    )


# ---------------------------------------------------------------------------
# Page 3: Temporal Landscape Queries (nyc_mobility.gold.*)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=60)
def fetch_temporal_coverage() -> pd.DataFrame:
    return _run_query(
        """
        SELECT
            source_month, month_start, service_code,
            eligible_rows, hourly_rows_sum, mapped_pickup_rows,
            expected_days, observed_days, transition_days,
            expected_clock_slots, observed_clock_slots, unexpected_spring_rows,
            lookup_version, status, failure_reason, processed_at
        FROM gold.temporal_coverage
        ORDER BY source_month, service_code;
        """
    )


@st.cache_data(ttl=60)
def fetch_temporal_hourly_series(
    p_start: dt.date,
    p_end: dt.date,
    geo_scope: str,
    borough: str | None,
    location_key: int | None,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.temporal_hourly_series(%s, %s, %s, %s, %s, %s::text[]);",
        (p_start, p_end, geo_scope, borough, location_key, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_temporal_daily_series(
    p_start: dt.date,
    p_end: dt.date,
    geo_scope: str,
    borough: str | None,
    location_key: int | None,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.temporal_daily_series(%s, %s, %s, %s, %s, %s::text[]);",
        (p_start, p_end, geo_scope, borough, location_key, list(services)),
    )


@st.cache_data(ttl=60)
def fetch_temporal_pickup_coverage(
    p_start: dt.date,
    p_end: dt.date,
    services: tuple[str, ...],
) -> pd.DataFrame:
    return _run_query(
        "SELECT * FROM gold.temporal_pickup_coverage(%s, %s, %s::text[]);",
        (p_start, p_end, list(services)),
    )


# ---------------------------------------------------------------------------
# Page 4: Financial Landscape Queries (nyc_mobility.gold.*)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=60)
def fetch_financial_coverage() -> pd.DataFrame:
    return _run_query(
        """
        SELECT
            source_month, month_start, service_code,
            silver_rows, unsupported_rows, payment_excluded_rows,
            missing_amount_rows, invalid_amount_rows, charge_rows,
            pay_rows, zero_pay_rows, neg_pay_rows,
            receipt_gap_rows, pre_launch_cbd_rows, pre_tip_sum_cents,
            status, failure_reason, processed_at
        FROM gold.financial_coverage
        ORDER BY source_month, service_code;
        """
    )


@st.cache_data(ttl=60)
def fetch_financial_monthly(months: tuple[dt.date, ...]) -> pd.DataFrame:
    return _run_query(
        """
        SELECT
            month_start, service_code, pickup_borough, payment_group, trip_tier,
            charge_trips, pre_tip_cents, fare_cents, taxes_bcf_cents, tolls_airport_cents,
            nys_known_trips, nys_pos_trips, nys_pos_cents,
            cbd_app_trips, cbd_pos_trips, cbd_pos_cents,
            dist_pre_tip_cents, valid_miles,
            pos_tip_trips, tip_cents,
            pay_trips, pay_cents, pay_rate_cents, pay_valid_miles, pay_valid_sec,
            pay_fare_pay_cents, pay_fare_base_cents
        FROM gold.fact_financial_monthly
        WHERE month_start = ANY(%s::date[])
        ORDER BY month_start, service_code, pickup_borough, payment_group, trip_tier;
        """,
        (list(months),),
    )


@st.cache_data(ttl=60)
def fetch_financial_bins(
    months: tuple[dt.date, ...],
    metric_type: str | None = None,
) -> pd.DataFrame:
    if metric_type is None:
        return _run_query(
            """
            SELECT month_start, service_code, pickup_borough, trip_tier, metric_type, bin_cents, trip_count
            FROM gold.fact_financial_bins
            WHERE month_start = ANY(%s::date[]);
            """,
            (list(months),),
        )
    return _run_query(
        """
        SELECT month_start, service_code, pickup_borough, trip_tier, metric_type, bin_cents, trip_count
        FROM gold.fact_financial_bins
        WHERE month_start = ANY(%s::date[])
          AND metric_type = %s;
        """,
        (list(months), metric_type),
    )
