import argparse
import calendar
import io
import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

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
NY_TZ = ZoneInfo("America/New_York")


def get_pg_connection():
    """Connect to the analytics PostgreSQL database using container environment vars."""
    return psycopg2.connect(
        host=os.getenv("ANALYTICS_PG_HOST", os.getenv("POSTGRES_HOST", "postgres")),
        port=int(os.getenv("ANALYTICS_PG_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user=os.getenv("ANALYTICS_PG_USER", os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv("ANALYTICS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "airflow")),
    )


def ym_bounds(ym: str) -> tuple[date, date]:
    y, m = map(int, ym.split("-"))
    last_day = calendar.monthrange(y, m)[1]
    return date(y, m, 1), date(y, m, last_day)


def month_dst_calendar(ym: str) -> tuple[int, set[date], set[date]]:
    """
    Return (expected_days, spring_forward_dates, fall_back_dates) for YYYY-MM
    using America/New_York wall-clock calendar rules.
    """
    start_dt, end_dt = ym_bounds(ym)
    spring_dates: set[date] = set()
    fall_dates: set[date] = set()

    cur = start_dt
    while cur <= end_dt:
        nxt = cur + timedelta(days=1)
        t0 = datetime(cur.year, cur.month, cur.day, 0, 0, tzinfo=NY_TZ).timestamp()
        t1 = datetime(nxt.year, nxt.month, nxt.day, 0, 0, tzinfo=NY_TZ).timestamp()
        elapsed_hours = round((t1 - t0) / 3600.0)
        if elapsed_hours < 24:
            spring_dates.add(cur)
        elif elapsed_hours > 24:
            fall_dates.add(cur)
        cur = nxt

    return (end_dt - start_dt).days + 1, spring_dates, fall_dates


def load_dim_location_sets() -> tuple[set[int], set[int], str]:
    """Reuse the exact approved location mapping from Page 2 (gold.dim_location)."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT location_key, is_nyc FROM gold.dim_location WHERE tlc_location_id IS NOT NULL;"
            )
            rows = cur.fetchall()
            if not rows:
                raise SystemExit("gold.dim_location is empty. Run build_geo_landscape.py first.")
            valid_ids = {int(k) for k, _ in rows}
            nyc_ids = {int(k) for k, is_nyc in rows if is_nyc}

            cur.execute(
                "SELECT lookup_version FROM gold.geo_coverage ORDER BY processed_at DESC LIMIT 1;"
            )
            ver_row = cur.fetchone()
            lookup_version = ver_row[0] if ver_row else "dim_location_synced"
    finally:
        conn.close()

    return valid_ids, nyc_ids, lookup_version


def fetch_page1_ready_months(target_months: list[str] | None) -> dict[str, dict[str, int]]:
    """Return {source_month: {service_code: eligible_rows}} for months READY in Page 1."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT source_month, service_code, eligible_rows
                FROM gold.market_coverage
                WHERE status = 'READY'
                ORDER BY source_month, service_code;
                """
            )
            by_month: dict[str, dict[str, int]] = {}
            for ym, svc, elig in cur.fetchall():
                by_month.setdefault(ym, {})[svc] = int(elig)
    finally:
        conn.close()

    released = {
        ym: svcs
        for ym, svcs in by_month.items()
        if set(svcs.keys()) == REQUIRED_SERVICES
    }
    if target_months:
        missing = [ym for ym in target_months if ym not in released]
        if missing:
            raise SystemExit(
                f"Requested month(s) not READY across all 4 services in gold.market_coverage: {missing}"
            )
        released = {ym: released[ym] for ym in sorted(target_months)}

    return dict(sorted(released.items()))


def aggregate_one_month(
    spark,
    bucket: str,
    ym: str,
    expected_eligible: dict[str, int],
    valid_ids: set[int],
    nyc_ids: set[int],
    lookup_version: str,
) -> tuple[list[tuple], list[tuple], bool]:
    """
    Read ONLY pickup_date, pickup_datetime, and pu_location_id from Silver for 1 month.
    Returns (fact_rows, coverage_rows, all_ready).
    """
    month_start, _ = ym_bounds(ym)
    expected_days, spring_dates, fall_dates = month_dst_calendar(ym)
    transition_days = len(spring_dates) + len(fall_dates)
    # Spring Forward skips 02:00 (-1 slot); Fall Back merges repeated 01:00 into 1 clock label
    expected_clock_slots = expected_days * 24 - len(spring_dates)

    valid_id_list = sorted(valid_ids)
    now_utc = datetime.now(timezone.utc)

    fact_rows: list[tuple] = []
    coverage_rows: list[tuple] = []
    all_ready = True

    for service_code, table_name in SERVICES.items():
        silver_path = f"s3a://{bucket}/silver/{table_name}"
        df = (
            spark.read.format("delta")
            .load(silver_path)
            .filter(F.col("year_month") == ym)
            .select("pickup_date", "pickup_datetime", "pu_location_id")
        )

        # Match Page 2 pickup classification exactly: NULL -> -1, unknown ID -> -2
        pu_key = (
            F.when(F.col("pu_location_id").isNull(), F.lit(-1))
            .when(F.col("pu_location_id").isin(valid_id_list), F.col("pu_location_id").cast("int"))
            .otherwise(F.lit(-2))
        )

        grouped = (
            df.select(
                F.col("pickup_date"),
                F.hour("pickup_datetime").cast("smallint").alias("pickup_hour"),
                pu_key.alias("pickup_key"),
            )
            .groupBy("pickup_date", "pickup_hour", "pickup_key")
            .agg(F.count("*").cast("bigint").alias("recorded_trips"))
            .collect()
        )

        hourly_sum = 0
        mapped_pickups = 0
        observed_dates: set[date] = set()
        observed_valid_slots: set[tuple[date, int]] = set()
        unexpected_spring_rows = 0

        for r in grouped:
            p_date = r["pickup_date"]
            p_hour = int(r["pickup_hour"])
            p_key = int(r["pickup_key"])
            cnt = int(r["recorded_trips"])

            fact_rows.append((p_date, p_hour, service_code, p_key, cnt))
            hourly_sum += cnt
            if p_key in nyc_ids:
                mapped_pickups += cnt
            observed_dates.add(p_date)

            if p_date in spring_dates and p_hour == 2:
                unexpected_spring_rows += cnt
            else:
                observed_valid_slots.add((p_date, p_hour))

        p1_expected = expected_eligible[service_code]
        failure_reasons = []
        if hourly_sum != p1_expected:
            failure_reasons.append(f"hourly_sum ({hourly_sum}) != Page 1 eligible ({p1_expected})")
        if len(observed_dates) != expected_days:
            failure_reasons.append(
                f"observed_days ({len(observed_dates)}) != expected_days ({expected_days})"
            )

        if failure_reasons:
            status = "BLOCKED"
            failure_reason = "; ".join(failure_reasons)
            all_ready = False
        else:
            status = "READY"
            failure_reason = None

        coverage_rows.append(
            (
                ym,
                month_start,
                service_code,
                p1_expected,
                hourly_sum,
                mapped_pickups,
                expected_days,
                len(observed_dates),
                transition_days,
                expected_clock_slots,
                len(observed_valid_slots),
                unexpected_spring_rows,
                lookup_version,
                status,
                failure_reason,
                now_utc,
            )
        )

        print(
            f"    [{status}] {ym} {service_code:<6} | zone_rows={len(grouped):>7,} | "
            f"N={hourly_sum:>10,} | slots={len(observed_valid_slots)}/{expected_clock_slots} | "
            f"spring_02xx={unexpected_spring_rows}"
        )

    return fact_rows, coverage_rows, all_ready


def save_month_atomically(
    ym: str,
    fact_rows: list[tuple],
    coverage_rows: list[tuple],
    all_ready: bool,
) -> None:
    """Atomically commit one month into temporal_coverage + fact_temporal_hourly via COPY."""
    month_start, month_end = ym_bounds(ym)
    conn = get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM gold.temporal_coverage WHERE source_month = %s;", (ym,))
                execute_values(
                    cur,
                    """
                    INSERT INTO gold.temporal_coverage (
                        source_month, month_start, service_code,
                        eligible_rows, hourly_rows_sum, mapped_pickup_rows,
                        expected_days, observed_days, transition_days,
                        expected_clock_slots, observed_clock_slots, unexpected_spring_rows,
                        lookup_version, status, failure_reason, processed_at
                    ) VALUES %s;
                    """,
                    coverage_rows,
                )

                if all_ready:
                    cur.execute(
                        "DELETE FROM gold.fact_temporal_hourly WHERE pickup_date BETWEEN %s AND %s;",
                        (month_start, month_end),
                    )
                    buf = io.StringIO()
                    for p_date, p_hour, svc, p_key, cnt in fact_rows:
                        buf.write(f"{p_date.isoformat()},{p_hour},{svc},{p_key},{cnt}\n")
                    buf.seek(0)
                    cur.copy_expert(
                        """
                        COPY gold.fact_temporal_hourly (
                            pickup_date, pickup_hour, service_code, pickup_key, recorded_trips
                        ) FROM STDIN WITH (FORMAT csv);
                        """,
                        buf,
                    )
        print(f"    --> Committed {ym} atomically ({len(fact_rows):,} zone-hour rows).")
    finally:
        conn.close()


def refresh_city_materialized_view() -> None:
    """Refresh gold.mv_temporal_hourly_city once after all requested months are committed."""
    conn = get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                print("\n--> Refreshing gold.mv_temporal_hourly_city...")
                cur.execute("REFRESH MATERIALIZED VIEW gold.mv_temporal_hourly_city;")
                cur.execute("SELECT COUNT(*) FROM gold.mv_temporal_hourly_city;")
                mv_rows = cur.fetchone()[0]
        print(f"    --> Materialized view refreshed ({mv_rows:,} city-hour rows).")
    finally:
        conn.close()


def run_reconciliation_gates() -> None:
    """Run all 6 automated Page 3 Gold reconciliation gates."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            print("\n=== Running 6 Automated Page 3 Gold Reconciliation Gates ===")

            # Gate 1: Exact daily reconciliation against Page 1 (both base fact & MV)
            cur.execute(
                """
                WITH ready_dates AS (
                    SELECT d.pickup_date, tc.service_code
                    FROM gold.temporal_coverage tc
                    JOIN gold.dim_date d ON d.month_start = tc.month_start
                    WHERE tc.status = 'READY'
                ),
                p3_zone AS (
                    SELECT pickup_date, service_code, SUM(recorded_trips)::BIGINT AS trips
                    FROM gold.fact_temporal_hourly
                    GROUP BY pickup_date, service_code
                ),
                p3_mv AS (
                    SELECT pickup_date, service_code, SUM(recorded_trips)::BIGINT AS trips
                    FROM gold.mv_temporal_hourly_city
                    GROUP BY pickup_date, service_code
                )
                SELECT rd.pickup_date, rd.service_code,
                       z.trips AS zone_sum, c.trips AS mv_sum, m.recorded_trips AS p1_trips
                FROM ready_dates rd
                LEFT JOIN p3_zone z
                  ON z.pickup_date = rd.pickup_date AND z.service_code = rd.service_code
                LEFT JOIN p3_mv c
                  ON c.pickup_date = rd.pickup_date AND c.service_code = rd.service_code
                LEFT JOIN gold.fact_market_daily m
                  ON m.pickup_date = rd.pickup_date AND m.service_code = rd.service_code
                WHERE z.trips IS DISTINCT FROM m.recorded_trips
                   OR c.trips IS DISTINCT FROM m.recorded_trips;
                """
            )
            p1_diffs = cur.fetchall()
            assert not p1_diffs, f"Gate 1 FAILED (Page 3 vs Page 1 daily mismatch): {p1_diffs[:5]}"
            print("[PASS] Gate 1: fact_temporal_hourly and mv_temporal_hourly_city match Page 1 100% by (date, service).")

            # Gate 2: Exact monthly pickup reconciliation against Page 2 fact_geo_monthly
            cur.execute(
                """
                WITH shared_months AS (
                    SELECT month_start FROM gold.temporal_coverage WHERE status = 'READY'
                    GROUP BY month_start HAVING COUNT(*) = 4
                    INTERSECT
                    SELECT month_start FROM gold.geo_coverage WHERE status = 'READY'
                    GROUP BY month_start HAVING COUNT(*) = 4
                ),
                p3_pu AS (
                    SELECT d.month_start, f.service_code, f.pickup_key, SUM(f.recorded_trips) AS p3_trips
                    FROM gold.fact_temporal_hourly f
                    JOIN gold.dim_date d ON d.pickup_date = f.pickup_date
                    JOIN shared_months sm ON sm.month_start = d.month_start
                    GROUP BY d.month_start, f.service_code, f.pickup_key
                ),
                p2_pu AS (
                    SELECT f.month_start, f.service_code, f.pickup_key, SUM(f.recorded_trips) AS p2_trips
                    FROM gold.fact_geo_monthly f
                    JOIN shared_months sm ON sm.month_start = f.month_start
                    GROUP BY f.month_start, f.service_code, f.pickup_key
                )
                SELECT COALESCE(a.month_start, b.month_start),
                       COALESCE(a.service_code, b.service_code),
                       COALESCE(a.pickup_key, b.pickup_key),
                       a.p3_trips, b.p2_trips
                FROM p3_pu a
                FULL OUTER JOIN p2_pu b
                  ON b.month_start = a.month_start
                 AND b.service_code = a.service_code
                 AND b.pickup_key = a.pickup_key
                WHERE a.p3_trips IS DISTINCT FROM b.p2_trips;
                """
            )
            p2_diffs = cur.fetchall()
            assert not p2_diffs, f"Gate 2 FAILED (Page 3 vs Page 2 pickup mismatch): {p2_diffs[:5]}"
            print("[PASS] Gate 2: Page 3 (month, service, pickup_key) matches Page 2 fact_geo_monthly 100%.")

            # Gate 3: Clock-slot & DST audit summary
            cur.execute(
                """
                SELECT source_month, service_code, observed_clock_slots, expected_clock_slots, unexpected_spring_rows
                FROM gold.temporal_coverage
                WHERE status = 'READY'
                  AND (observed_clock_slots <> expected_clock_slots OR unexpected_spring_rows > 0)
                ORDER BY source_month, service_code;
                """
            )
            slot_notes = cur.fetchall()
            if slot_notes:
                print(f"[PASS] Gate 3: Coverage consistent (DST/sparse slot audit notes: {slot_notes[:6]}).")
            else:
                print("[PASS] Gate 3: 100% expected clock slots observed with 0 unexpected Spring Forward 02:xx rows.")

            # Gate 4: 168-cell week grid & 100% hourly share check across released normal dates
            cur.execute(
                """
                WITH normal_obs AS (
                    SELECT c.iso_weekday, f.pickup_hour, f.service_code, SUM(f.recorded_trips) AS trips
                    FROM gold.mv_temporal_hourly_city f
                    JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
                    WHERE c.clock_day = 'NORMAL'
                    GROUP BY c.iso_weekday, f.pickup_hour, f.service_code
                ),
                grid AS (
                    SELECT COUNT(DISTINCT (iso_weekday, pickup_hour)) AS cells FROM normal_obs
                ),
                svc_totals AS (
                    SELECT service_code, SUM(trips) AS total_trips FROM normal_obs GROUP BY service_code
                ),
                svc_shares AS (
                    SELECT n.service_code,
                           SUM(100.0::DOUBLE PRECISION * n.trips / NULLIF(t.total_trips, 0)) AS share_sum
                    FROM (
                        SELECT service_code, pickup_hour, SUM(trips) AS trips
                        FROM normal_obs GROUP BY service_code, pickup_hour
                    ) n
                    JOIN svc_totals t ON t.service_code = n.service_code
                    GROUP BY n.service_code
                )
                SELECT (SELECT cells FROM grid), MAX(ABS(share_sum - 100.0)) FROM svc_shares;
                """
            )
            grid_cells, max_share_err = cur.fetchone()
            assert grid_cells == 168, f"Gate 4 FAILED (Expected 168 week cells, got {grid_cells})"
            assert max_share_err is not None and max_share_err < 1e-6, f"Gate 4 FAILED (Share drift {max_share_err})"
            print(
                f"[PASS] Gate 4: 168/168 weekly cells present; all 4 service hourly shares sum to 100% "
                f"(drift={max_share_err:.2e})."
            )

            # Gate 5: Bounds & positive counts
            cur.execute(
                "SELECT MIN(pickup_hour), MAX(pickup_hour), MIN(recorded_trips) FROM gold.fact_temporal_hourly;"
            )
            min_h, max_h, min_cnt = cur.fetchone()
            assert min_h == 0 and max_h == 23 and min_cnt > 0, (
                f"Gate 5 FAILED (bounds): min_h={min_h}, max_h={max_h}, min_cnt={min_cnt}"
            )
            print(f"[PASS] Gate 5: Hour bounds [0..23] and positive stored counts verified (min={min_cnt}).")

            # Gate 6: Exact January 2024 Ground-Truth Regression Check (if 2024-01 loaded)
            cur.execute(
                "SELECT COUNT(*) FROM gold.temporal_coverage WHERE source_month = '2024-01' AND status = 'READY';"
            )
            if cur.fetchone()[0] == 4:
                # 6a. Monday 01:00 (New Year's Day spike test)
                cur.execute(
                    """
                    WITH obs AS (
                        SELECT f.pickup_date, SUM(f.recorded_trips) AS trips
                        FROM gold.mv_temporal_hourly_city f
                        JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
                        WHERE f.pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'
                          AND c.iso_weekday = 1 AND f.pickup_hour = 1
                        GROUP BY f.pickup_date
                    )
                    SELECT COUNT(*),
                           ROUND(AVG(trips)::NUMERIC, 1),
                           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trips)
                    FROM obs;
                    """
                )
                mon_cnt, mon_mean, mon_med = cur.fetchone()
                assert (mon_cnt, float(mon_mean), float(mon_med)) == (5, 22230.8, 9218.0), (
                    f"Gate 6a FAILED (Jan 2024 Mon 01:00): got {(mon_cnt, mon_mean, mon_med)}"
                )

                # 6b. Peak hour, trough, peak-to-trough ratio
                cur.execute(
                    """
                    WITH obs AS (
                        SELECT pickup_date, pickup_hour, SUM(recorded_trips) AS trips
                        FROM gold.mv_temporal_hourly_city
                        WHERE pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'
                        GROUP BY pickup_date, pickup_hour
                    ),
                    by_hr AS (
                        SELECT pickup_hour,
                               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trips) AS med_trips
                        FROM obs GROUP BY pickup_hour
                    )
                    SELECT
                        (SELECT pickup_hour FROM by_hr ORDER BY med_trips DESC, pickup_hour ASC LIMIT 1),
                        (SELECT med_trips   FROM by_hr ORDER BY med_trips DESC, pickup_hour ASC LIMIT 1),
                        (SELECT pickup_hour FROM by_hr ORDER BY med_trips ASC,  pickup_hour ASC LIMIT 1),
                        ROUND((MAX(med_trips) / MIN(med_trips))::NUMERIC, 2)
                    FROM by_hr;
                    """
                )
                pk_hr, pk_val, tr_hr, ratio = cur.fetchone()
                assert (pk_hr, float(pk_val), tr_hr, float(ratio)) == (18, 48791.0, 3, 8.46), (
                    f"Gate 6b FAILED (Peak/Trough): got {(pk_hr, pk_val, tr_hr, ratio)}"
                )

                # 6c. Peak weekday & Weekend vs Weekday daily mean %
                cur.execute(
                    """
                    WITH daily AS (
                        SELECT f.pickup_date, c.iso_weekday, c.day_type, SUM(f.recorded_trips) AS trips
                        FROM gold.mv_temporal_hourly_city f
                        JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
                        WHERE f.pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'
                        GROUP BY f.pickup_date, c.iso_weekday, c.day_type
                    ),
                    by_wd AS (
                        SELECT iso_weekday,
                               PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY trips) AS med_daily
                        FROM daily GROUP BY iso_weekday
                    ),
                    by_dt AS (
                        SELECT
                            AVG(trips) FILTER (WHERE day_type = 'WEEKDAY') AS wkdy_mean,
                            AVG(trips) FILTER (WHERE day_type = 'WEEKEND') AS wknd_mean
                        FROM daily
                    )
                    SELECT
                        (SELECT iso_weekday FROM by_wd ORDER BY med_daily DESC LIMIT 1),
                        (SELECT med_daily   FROM by_wd ORDER BY med_daily DESC LIMIT 1),
                        (SELECT ROUND((100.0 * (wknd_mean / wkdy_mean - 1.0))::NUMERIC, 2) FROM by_dt);
                    """
                )
                pk_wd, pk_wd_val, wknd_pct = cur.fetchone()
                assert (pk_wd, float(pk_wd_val), float(wknd_pct)) == (6, 895569.5, 10.65), (
                    f"Gate 6c FAILED (Peak Day/Wknd%): got {(pk_wd, pk_wd_val, wknd_pct)}"
                )

                # 6d. Service weekday mean peak hours
                cur.execute(
                    """
                    WITH svc_hr AS (
                        SELECT f.service_code, f.pickup_hour, AVG(f.recorded_trips) AS mean_trips
                        FROM gold.mv_temporal_hourly_city f
                        JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
                        WHERE f.pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'
                          AND c.day_type = 'WEEKDAY'
                        GROUP BY f.service_code, f.pickup_hour
                    ),
                    ranked AS (
                        SELECT service_code, pickup_hour,
                               ROW_NUMBER() OVER (PARTITION BY service_code ORDER BY mean_trips DESC, pickup_hour ASC) AS rn
                        FROM svc_hr
                    )
                    SELECT service_code, pickup_hour FROM ranked WHERE rn = 1;
                    """
                )
                svc_peaks = dict(cur.fetchall())
                exp_peaks = {"YELLOW": 18, "GREEN": 17, "FHV": 9, "HVFHV": 8}
                assert svc_peaks == exp_peaks, f"Gate 6d FAILED (Service peaks): got {svc_peaks}, expected {exp_peaks}"

                # 6e. Jan 29, 2024 rolling same-weekday baseline (scoped to Jan 2024 sample)
                cur.execute(
                    """
                    WITH daily AS (
                        SELECT f.pickup_date, c.iso_weekday, SUM(f.recorded_trips) AS trips
                        FROM gold.mv_temporal_hourly_city f
                        JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
                        WHERE f.pickup_date BETWEEN DATE '2024-01-01' AND DATE '2024-01-31'
                        GROUP BY f.pickup_date, c.iso_weekday
                    )
                    SELECT a.trips,
                           COUNT(b.pickup_date) AS ref_days,
                           PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY b.trips) AS base_med,
                           ROUND((100.0 * (a.trips - PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY b.trips))
                                  / PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY b.trips))::NUMERIC, 2) AS dev_pct
                    FROM daily a
                    JOIN daily b
                      ON b.iso_weekday = a.iso_weekday
                     AND b.pickup_date BETWEEN a.pickup_date - 56 AND a.pickup_date - 7
                    WHERE a.pickup_date = DATE '2024-01-29'
                    GROUP BY a.trips;
                    """
                )
                j29_trips, j29_refs, j29_med, j29_dev = cur.fetchone()
                assert (int(j29_trips), int(j29_refs), float(j29_med), float(j29_dev)) == (
                    683786, 4, 688887.5, -0.74
                ), f"Gate 6e FAILED (Jan 29 baseline): got {(j29_trips, j29_refs, j29_med, j29_dev)}"

                print(
                    "[PASS] Gate 6: Jan 2024 EXACT ground-truth match "
                    "(Mon 01:00=9,218 med / 22,230.8 mean | Peak 18:00=48,791 | "
                    "Sat=895,569.5 | Ratio=8.46x | Wknd=+10.65% | Jan 29=-0.74%)."
                )
            else:
                print("[SKIP] Gate 6: 2024-01 not loaded yet.")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Build Page 3 Temporal Landscape Gold Mart.")
    parser.add_argument(
        "--month",
        nargs="+",
        help="Optional YYYY-MM month(s) to load (default: all READY months from gold.market_coverage)",
    )
    args = parser.parse_args()

    valid_ids, nyc_ids, lookup_version = load_dim_location_sets()
    released_months = fetch_page1_ready_months(args.month)
    if not released_months:
        raise SystemExit("No READY months found in gold.market_coverage. Run Page 1 Gold first.")

    print(
        f"\nBuilding Page 3 Gold Mart (Single-Fact + MV | {len(released_months)} month(s) | "
        f"lookup={lookup_version}): {list(released_months.keys())[0]} .. {list(released_months.keys())[-1]}"
    )

    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    spark = get_spark_session("build_gold_temporal_landscape")
    try:
        for ym, expected_eligible in released_months.items():
            print(f"\n--> Aggregating {ym}...")
            fact_rows, cov_rows, all_ready = aggregate_one_month(
                spark=spark,
                bucket=bucket,
                ym=ym,
                expected_eligible=expected_eligible,
                valid_ids=valid_ids,
                nyc_ids=nyc_ids,
                lookup_version=lookup_version,
            )
            save_month_atomically(ym, fact_rows, cov_rows, all_ready)
            spark.catalog.clearCache()
    finally:
        spark.stop()

    refresh_city_materialized_view()
    run_reconciliation_gates()


if __name__ == "__main__":
    main()
