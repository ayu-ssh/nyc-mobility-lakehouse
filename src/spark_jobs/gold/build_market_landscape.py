import argparse
import calendar
import os
from datetime import date

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


SERVICES = {
    "YELLOW": "yellow_trips",
    "GREEN": "green_trips",
    "FHV": "fhv_trips",
    "HVFHV": "hvfhv_trips",
}
REQUIRED_SERVICES = set(SERVICES.keys())


def get_pg_connection():
    """Connect to the analytics PostgreSQL database using container environment vars."""
    return psycopg2.connect(
        host=os.getenv("ANALYTICS_PG_HOST", os.getenv("POSTGRES_HOST", "postgres")),
        port=int(os.getenv("ANALYTICS_PG_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user=os.getenv("ANALYTICS_PG_USER", os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv("ANALYTICS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "airflow")),
    )


def build_coverage_and_released_months(control_rows: list[dict]) -> tuple[list[tuple], list[str]]:
    """
    Apply the all-or-nothing month release gate:
    A month is released ONLY when all 4 services exist and are READY.
    Any READY service in a partial month is recorded as HELD until all 4 arrive.
    """
    ready_by_month: dict[str, set[str]] = {}
    for r in control_rows:
        if r["status"] == "READY":
            ready_by_month.setdefault(r["year_month"], set()).add(r["service_code"])

    released_months = sorted(
        ym for ym, svcs in ready_by_month.items() if svcs == REQUIRED_SERVICES
    )
    released_set = set(released_months)

    coverage_tuples = []
    for r in control_rows:
        ym = r["year_month"]
        status = r["status"]
        if status == "READY" and ym not in released_set:
            status = "HELD"

        coverage_tuples.append(
            (
                ym,
                r["service_code"],
                r["source_file"],
                int(r["source_rows"]),
                int(r["bad_pickup_rows"]),
                int(r["outside_month_rows"]),
                int(r["void_rows"]),
                int(r["eligible_rows"]),
                None if r["negative_total_rows"] is None else int(r["negative_total_rows"]),
                int(r["expected_days"]),
                int(r["observed_days"]),
                status,
                r["processed_at"],
            )
        )

    return coverage_tuples, released_months


def aggregate_daily_trips(spark, bucket: str, released_months: list[str]) -> list[tuple]:
    """Read ONLY pickup_date from Silver for released months and count daily trips."""
    if not released_months:
        return []

    daily_rows: list[tuple] = []
    for service_code, table_name in SERVICES.items():
        silver_path = f"s3a://{bucket}/silver/{table_name}"
        print(f"--> Aggregating daily counts from silver/{table_name} ({len(released_months)} months)...")

        agg_df = (
            spark.read.format("delta")
            .load(silver_path)
            .filter(F.col("year_month").isin(released_months))
            .groupBy("pickup_date")
            .agg(F.count("*").cast("bigint").alias("recorded_trips"))
            .orderBy("pickup_date")
        )

        for r in agg_df.collect():
            daily_rows.append((r["pickup_date"], service_code, int(r["recorded_trips"])))

    return daily_rows


def ym_bounds(ym: str) -> tuple[date, date]:
    y, m = map(int, ym.split("-"))
    return date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])


def load_postgres_atomically(
    coverage_tuples: list[tuple],
    daily_rows: list[tuple],
    target_months: list[str] | None = None,
    released_months: list[str] | None = None,
) -> None:
    """
    Atomically refresh gold.market_coverage and gold.fact_market_daily in 1 transaction.
    When target_months is provided, only those month(s) are replaced (incremental mode).
    """
    conn = get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                if target_months:
                    cur.execute(
                        "DELETE FROM gold.market_coverage WHERE source_month = ANY(%s);",
                        (target_months,),
                    )
                    for ym in target_months:
                        start_dt, end_dt = ym_bounds(ym)
                        cur.execute(
                            "DELETE FROM gold.fact_market_daily WHERE pickup_date BETWEEN %s AND %s;",
                            (start_dt, end_dt),
                        )
                else:
                    cur.execute("DELETE FROM gold.fact_market_daily;")
                    cur.execute("DELETE FROM gold.market_coverage;")

                if coverage_tuples:
                    execute_values(
                        cur,
                        """
                        INSERT INTO gold.market_coverage (
                            source_month, service_code, source_file,
                            source_rows, bad_pickup_rows, outside_month_rows,
                            void_rows, eligible_rows, negative_total_rows,
                            expected_days, observed_days, status, processed_at
                        ) VALUES %s
                        """,
                        coverage_tuples,
                    )

                if daily_rows:
                    execute_values(
                        cur,
                        """
                        INSERT INTO gold.fact_market_daily (
                            pickup_date, service_code, recorded_trips
                        ) VALUES %s
                        """,
                        daily_rows,
                    )
        mode_lbl = f"incremental {len(target_months)} mo" if target_months else "full refresh"
        rel_lbl = len(released_months) if released_months is not None else "all"
        print(
            f"\nLoaded PostgreSQL atomically ({mode_lbl}, {rel_lbl} released mo): "
            f"{len(coverage_tuples)} coverage rows, {len(daily_rows)} daily fact rows."
        )
    finally:
        conn.close()


def run_reconciliation_gates() -> None:
    """Run all 6 automated Page 1 Gold reconciliation assertions."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            print("\n=== Running 6 Automated Gold Reconciliation Gates ===")

            # Gate 1: Exact Silver-to-Gold sum match per (source_month, service_code)
            cur.execute(
                """
                SELECT mc.source_month, mc.service_code, mc.eligible_rows,
                       COALESCE(SUM(f.recorded_trips), 0) AS gold_trips
                FROM gold.market_coverage mc
                LEFT JOIN gold.dim_date d ON d.year_month = mc.source_month
                LEFT JOIN gold.fact_market_daily f
                       ON f.pickup_date = d.pickup_date AND f.service_code = mc.service_code
                WHERE mc.status = 'READY'
                GROUP BY mc.source_month, mc.service_code, mc.eligible_rows
                HAVING mc.eligible_rows <> COALESCE(SUM(f.recorded_trips), 0);
                """
            )
            mismatches = cur.fetchall()
            assert not mismatches, f"Gate 1 FAILED (Silver vs Gold sum mismatch): {mismatches}"
            print("[PASS] Gate 1: Every READY (month, service) matches Silver eligible_rows 100%.")

            # Gate 2: Exact row-accounting equation
            cur.execute(
                """
                SELECT source_month, service_code
                FROM gold.market_coverage
                WHERE source_rows <> (bad_pickup_rows + outside_month_rows + void_rows + eligible_rows);
                """
            )
            unbalanced = cur.fetchall()
            assert not unbalanced, f"Gate 2 FAILED (Row accounting): {unbalanced}"
            print("[PASS] Gate 2: source_rows == bad + outside + void + eligible on all rows.")

            # Gate 3: Exact 4 * expected_days rows per released month & zero day gaps
            cur.execute(
                """
                WITH ready_months AS (
                    SELECT source_month, MAX(expected_days) AS expected_days
                    FROM gold.market_coverage
                    WHERE status = 'READY'
                    GROUP BY source_month
                )
                SELECT rm.source_month, rm.expected_days * 4 AS expected_rows, COUNT(f.pickup_date) AS actual_rows
                FROM ready_months rm
                LEFT JOIN gold.dim_date d ON d.year_month = rm.source_month
                LEFT JOIN gold.fact_market_daily f ON f.pickup_date = d.pickup_date
                GROUP BY rm.source_month, rm.expected_days
                HAVING COUNT(f.pickup_date) <> rm.expected_days * 4;
                """
            )
            day_gaps = cur.fetchall()
            assert not day_gaps, f"Gate 3 FAILED (Month day count mismatch): {day_gaps}"
            print("[PASS] Gate 3: Every released month has exact 4 * expected_days rows.")

            # Find full released date range for Gates 4 & 5
            cur.execute("SELECT MIN(pickup_date), MAX(pickup_date), MIN(recorded_trips) FROM gold.fact_market_daily;")
            min_date, max_date, min_trips = cur.fetchone()
            assert min_trips is not None and min_trips >= 0, f"Gate 6 FAILED (Negative trips): {min_trips}"

            # Gate 4: Shares sum to 100.0 across the full released span
            cur.execute(
                """
                SELECT ABS(SUM(share_pct) - 100.0)
                FROM gold.market_period(%s, %s)
                WHERE service_code <> 'ALL';
                """,
                (min_date, max_date),
            )
            share_err = cur.fetchone()[0]
            assert share_err is not None and share_err < 1e-6, f"Gate 4 FAILED (Share sum drift): {share_err}"
            print(f"[PASS] Gate 4: 4-service shares sum to 100.000000% (drift={share_err:.2e}).")

            # Gate 5: Waterfall reconciliation (2025 vs 2024 if both complete)
            cur.execute(
                """
                WITH cmp AS (
                    SELECT * FROM gold.market_compare('2025-01-01', '2025-12-31', '2024-01-01', '2024-12-31')
                )
                SELECT
                    BOOL_AND(is_complete),
                    SUM(net_trips) FILTER (WHERE service_code <> 'ALL')
                        - MAX(net_trips) FILTER (WHERE service_code = 'ALL') AS net_diff,
                    ABS(SUM(share_change_pp) FILTER (WHERE service_code <> 'ALL')) AS share_chg_err,
                    ABS(
                        SUM(contribution_pp) FILTER (WHERE service_code <> 'ALL')
                        - MAX(trip_growth_pct) FILTER (WHERE service_code = 'ALL')
                    ) AS contrib_err
                FROM cmp;
                """
            )
            is_comp, net_diff, share_chg_err, contrib_err = cur.fetchone()
            if is_comp:
                assert net_diff == 0, f"Gate 5 FAILED (net_trips diff): {net_diff}"
                assert share_chg_err < 1e-6, f"Gate 5 FAILED (share_change_pp sum): {share_chg_err}"
                assert contrib_err < 1e-6, f"Gate 5 FAILED (contribution_pp vs ALL growth): {contrib_err}"
                print(
                    f"[PASS] Gate 5: 2025 vs 2024 waterfall reconciles exactly "
                    f"(net_diff={net_diff}, share_chg_err={share_chg_err:.2e}, contrib_err={contrib_err:.2e})."
                )
            else:
                print("[SKIP] Gate 5: Full 2024 & 2025 not both complete yet.")

            # Gate 6: Non-negative counts
            print(f"[PASS] Gate 6: Non-negative counts verified (min daily trips = {min_trips:,}).")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Build Page 1 Market Landscape Gold Mart.")
    parser.add_argument(
        "--month",
        nargs="+",
        help="Optional YYYY-MM month(s) to load incrementally (default: full refresh of all months)",
    )
    args = parser.parse_args()
    target_months = sorted(set(args.month)) if args.month else None

    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    control_path = f"s3a://{bucket}/silver/file_control"

    spark = get_spark_session("build_gold_market_landscape")
    try:
        ctrl_df = spark.read.format("delta").load(control_path)
        if target_months:
            ctrl_df = ctrl_df.filter(F.col("year_month").isin(target_months))

        control_rows = [
            r.asDict()
            for r in ctrl_df.orderBy("year_month", "service_code").collect()
        ]
        if not control_rows:
            scope = f"month(s) {target_months}" if target_months else "silver/file_control"
            raise SystemExit(f"No rows found in silver/file_control for {scope}. Run Silver first.")

        coverage_tuples, released_months = build_coverage_and_released_months(control_rows)
        if released_months:
            print(
                f"Released months (all 4 services READY): {len(released_months)} -> "
                f"{released_months[0]} .. {released_months[-1]}"
            )
        else:
            print("Released months (all 4 services READY): 0 (partial/non-READY rows recorded as HELD/audit)")

        daily_rows = aggregate_daily_trips(spark, bucket, released_months)
    finally:
        spark.stop()

    load_postgres_atomically(
        coverage_tuples,
        daily_rows,
        target_months=target_months,
        released_months=released_months,
    )
    run_reconciliation_gates()


if __name__ == "__main__":
    main()
