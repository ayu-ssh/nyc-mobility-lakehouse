import argparse
import csv
import hashlib
import io
import os
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import functions as F

from src.spark_jobs.spark_session import get_spark_session


LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
LOOKUP_LOCAL_PATH = Path("data/reference/taxi_zone_lookup.csv")

SERVICES = {
    "YELLOW": "yellow_trips",
    "GREEN": "green_trips",
    "FHV": "fhv_trips",
    "HVFHV": "hvfhv_trips",
}
REQUIRED_SERVICES = set(SERVICES.keys())
NYC_BOROUGHS = {"Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island"}
AIRPORT_CODES = {1: "EWR", 132: "JFK", 138: "LGA"}


def get_pg_connection():
    """Connect to the analytics PostgreSQL database using container environment vars."""
    return psycopg2.connect(
        host=os.getenv("ANALYTICS_PG_HOST", os.getenv("POSTGRES_HOST", "postgres")),
        port=int(os.getenv("ANALYTICS_PG_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user=os.getenv("ANALYTICS_PG_USER", os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv("ANALYTICS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "airflow")),
    )


def load_taxi_zone_lookup() -> tuple[list[tuple], set[int], set[int], str]:
    """
    Download (if needed) and validate official TLC taxi_zone_lookup.csv.
    Returns:
      - rows ready for gold.dim_location (265 TLC zones + 2 placeholders)
      - valid_ids: all integer TLC IDs present in lookup
      - nyc_ids: subset of TLC IDs belonging strictly to the 5 NYC boroughs
      - lookup_version: short SHA-256 fingerprint of the CSV snapshot
    """
    LOOKUP_LOCAL_PATH.parent.mkdir(parents=True, exist_ok=True)
    if not LOOKUP_LOCAL_PATH.exists():
        print(f"--> Downloading official TLC lookup CSV to {LOOKUP_LOCAL_PATH}...")
        urllib.request.urlretrieve(LOOKUP_URL, LOOKUP_LOCAL_PATH)

    raw_bytes = LOOKUP_LOCAL_PATH.read_bytes()
    lookup_version = "tlc_" + hashlib.sha256(raw_bytes).hexdigest()[:12]

    dim_rows: list[tuple] = []
    valid_ids: set[int] = set()
    nyc_ids: set[int] = set()

    with LOOKUP_LOCAL_PATH.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            loc_id = int(row["LocationID"].strip())
            if loc_id in valid_ids:
                raise ValueError(f"Duplicate LocationID {loc_id} found in taxi_zone_lookup.csv")

            raw_borough = (row.get("Borough") or "").strip()
            raw_zone = (row.get("Zone") or "").strip()
            raw_svc_zone = (row.get("service_zone") or "").strip()
            svc_zone = None if raw_svc_zone in ("", "N/A", "NV") else raw_svc_zone

            if raw_borough in NYC_BOROUGHS:
                geo_status = "NYC_VALID"
                borough = raw_borough
                zone_name = raw_zone or f"Zone {loc_id}"
                is_nyc = True
                nyc_ids.add(loc_id)
            elif loc_id == 1 and raw_borough == "EWR":
                geo_status = "EWR"
                borough = "EWR"
                zone_name = raw_zone or "Newark Airport"
                is_nyc = False
            elif loc_id == 264:
                geo_status = "UNKNOWN"
                borough = "Unknown"
                zone_name = "Unknown"
                is_nyc = False
            elif loc_id == 265:
                geo_status = "OUTSIDE_NYC"
                borough = "Outside NYC"
                zone_name = "Outside of NYC"
                is_nyc = False
            else:
                raise ValueError(
                    f"Unrecognized TLC lookup row: LocationID={loc_id}, Borough='{raw_borough}'. "
                    "Review before publishing."
                )

            valid_ids.add(loc_id)
            dim_rows.append(
                (
                    loc_id,
                    loc_id,
                    borough,
                    zone_name,
                    svc_zone,
                    geo_status,
                    AIRPORT_CODES.get(loc_id),
                    is_nyc,
                )
            )

    # Add the 2 internal non-plotted placeholders (-1 MISSING, -2 UNMAPPED)
    dim_rows.append((-1, None, "Missing", "Missing Location ID", None, "MISSING", None, False))
    dim_rows.append((-2, None, "Unmapped", "Unmapped Location ID", None, "UNMAPPED", None, False))

    return dim_rows, valid_ids, nyc_ids, lookup_version


def upsert_dim_location(dim_rows: list[tuple]) -> None:
    """Load or update gold.dim_location atomically."""
    conn = get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO gold.dim_location (
                        location_key, tlc_location_id, borough, zone_name,
                        service_zone, geo_status, airport_code, is_nyc
                    ) VALUES %s
                    ON CONFLICT (location_key) DO UPDATE SET
                        tlc_location_id = EXCLUDED.tlc_location_id,
                        borough         = EXCLUDED.borough,
                        zone_name       = EXCLUDED.zone_name,
                        service_zone    = EXCLUDED.service_zone,
                        geo_status      = EXCLUDED.geo_status,
                        airport_code    = EXCLUDED.airport_code,
                        is_nyc          = EXCLUDED.is_nyc;
                    """,
                    dim_rows,
                )
        print(f"Upserted {len(dim_rows)} rows into gold.dim_location.")
    finally:
        conn.close()


def fetch_page1_ready_months(target_months: list[str] | None) -> dict[str, dict[str, int]]:
    """
    Read upstream Page 1 market_coverage.
    Returns {source_month: {service_code: eligible_rows}} ONLY for months where
    all 4 services are READY in Page 1.
    """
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


def ym_to_month_start(ym: str) -> date:
    y, m = map(int, ym.split("-"))
    return date(y, m, 1)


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
    Read ONLY pu_location_id and do_location_id from Silver for one month (4 services).
    Returns (fact_rows, coverage_rows, all_ready).
    """
    month_start = ym_to_month_start(ym)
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
            .select("pu_location_id", "do_location_id")
        )

        # Classify pickup & drop-off independently (NULL -> -1, unknown ID -> -2)
        pu_key = (
            F.when(F.col("pu_location_id").isNull(), F.lit(-1))
            .when(F.col("pu_location_id").isin(valid_id_list), F.col("pu_location_id").cast("int"))
            .otherwise(F.lit(-2))
        )
        do_key = (
            F.when(F.col("do_location_id").isNull(), F.lit(-1))
            .when(F.col("do_location_id").isin(valid_id_list), F.col("do_location_id").cast("int"))
            .otherwise(F.lit(-2))
        )

        grouped = (
            df.select(pu_key.alias("pickup_key"), do_key.alias("dropoff_key"))
            .groupBy("pickup_key", "dropoff_key")
            .agg(F.count("*").cast("bigint").alias("recorded_trips"))
            .collect()
        )

        both_valid = 0
        pickup_only = 0
        dropoff_only = 0
        neither_valid = 0
        unmapped_pu = 0
        unmapped_do = 0

        for r in grouped:
            pk = int(r["pickup_key"])
            dk = int(r["dropoff_key"])
            cnt = int(r["recorded_trips"])
            fact_rows.append((month_start, service_code, pk, dk, cnt))

            pu_ok = pk in nyc_ids
            do_ok = dk in nyc_ids
            if pu_ok and do_ok:
                both_valid += cnt
            elif pu_ok:
                pickup_only += cnt
            elif do_ok:
                dropoff_only += cnt
            else:
                neither_valid += cnt

            if pk == -2:
                unmapped_pu += cnt
            if dk == -2:
                unmapped_do += cnt

        total_rows = both_valid + pickup_only + dropoff_only + neither_valid
        p1_expected = expected_eligible[service_code]

        if total_rows != p1_expected:
            status = "BLOCKED"
            failure_reason = f"Silver geo sum ({total_rows}) != Page 1 eligible ({p1_expected})"
            all_ready = False
        else:
            status = "READY"
            failure_reason = None

        coverage_rows.append(
            (
                ym,
                month_start,
                service_code,
                total_rows,
                both_valid,
                pickup_only,
                dropoff_only,
                neither_valid,
                unmapped_pu,
                unmapped_do,
                lookup_version,
                status,
                failure_reason,
                now_utc,
            )
        )

        print(
            f"    [{status}] {ym} {service_code:<6} | pairs={len(grouped):>6,} | "
            f"N={total_rows:>10,} | B={both_valid:>10,} "
            f"({(both_valid / total_rows * 100) if total_rows else 0:.2f}%)"
        )

    return fact_rows, coverage_rows, all_ready


def save_month_atomically(
    ym: str,
    fact_rows: list[tuple],
    coverage_rows: list[tuple],
    all_ready: bool,
) -> None:
    """
    Publish one month atomically into PostgreSQL using fast CSV COPY.
    If any of the 4 services failed, record BLOCKED coverage and leave fact untouched.
    """
    month_start = ym_to_month_start(ym)
    conn = get_pg_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM gold.geo_coverage WHERE source_month = %s;", (ym,))
                execute_values(
                    cur,
                    """
                    INSERT INTO gold.geo_coverage (
                        source_month, month_start, service_code,
                        eligible_rows, both_valid_rows, pickup_only_rows,
                        dropoff_only_rows, neither_valid_rows,
                        unmapped_pickup_rows, unmapped_dropoff_rows,
                        lookup_version, status, failure_reason, processed_at
                    ) VALUES %s;
                    """,
                    coverage_rows,
                )

                if all_ready:
                    cur.execute(
                        "DELETE FROM gold.fact_geo_monthly WHERE month_start = %s;",
                        (month_start,),
                    )
                    buf = io.StringIO()
                    for ms, svc, pk, dk, cnt in fact_rows:
                        buf.write(f"{ms.isoformat()},{svc},{pk},{dk},{cnt}\n")
                    buf.seek(0)
                    cur.copy_expert(
                        """
                        COPY gold.fact_geo_monthly (
                            month_start, service_code, pickup_key, dropoff_key, recorded_trips
                        ) FROM STDIN WITH (FORMAT csv);
                        """,
                        buf,
                    )
        print(f"    --> Committed {ym} atomically ({len(fact_rows):,} route rows).")
    finally:
        conn.close()


def run_reconciliation_gates() -> None:
    """Run all 6 automated Page 2 Gold reconciliation gates."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            print("\n=== Running 6 Automated Page 2 Gold Reconciliation Gates ===")

            # Gate 1: Exact monthly reconciliation to Page 1 fact_market_daily
            cur.execute(
                """
                WITH geo_m AS (
                    SELECT month_start, service_code, SUM(recorded_trips) AS geo_trips
                    FROM gold.fact_geo_monthly
                    GROUP BY month_start, service_code
                ),
                mkt_m AS (
                    SELECT d.month_start, f.service_code, SUM(f.recorded_trips) AS mkt_trips
                    FROM gold.fact_market_daily f
                    JOIN gold.dim_date d ON d.pickup_date = f.pickup_date
                    GROUP BY d.month_start, f.service_code
                )
                SELECT g.month_start, g.service_code, g.geo_trips, m.mkt_trips
                FROM geo_m g
                LEFT JOIN mkt_m m
                       ON m.month_start = g.month_start AND m.service_code = g.service_code
                WHERE g.geo_trips IS DISTINCT FROM m.mkt_trips;
                """
            )
            diffs = cur.fetchall()
            assert not diffs, f"Gate 1 FAILED (Page 2 vs Page 1 mismatch): {diffs}"
            print("[PASS] Gate 1: Every published (month, service) matches Page 1 fact_market_daily 100%.")

            # Gate 2: 4-way mutually exclusive partition check
            cur.execute(
                """
                SELECT source_month, service_code
                FROM gold.geo_coverage
                WHERE status = 'READY'
                  AND eligible_rows <> (both_valid_rows + pickup_only_rows + dropoff_only_rows + neither_valid_rows);
                """
            )
            bad_part = cur.fetchall()
            assert not bad_part, f"Gate 2 FAILED (4-way partition mismatch): {bad_part}"
            print("[PASS] Gate 2: eligible_rows == both + pickup_only + dropoff_only + neither on all READY rows.")

            # Gate 3: Endpoint coverage consistency (P, D, B vs geo_coverage)
            cur.execute(
                """
                SELECT
                    gc.source_month, gc.service_code,
                    (gc.both_valid_rows + gc.pickup_only_rows) AS exp_p,
                    SUM(f.recorded_trips) FILTER (WHERE p.is_nyc) AS act_p,
                    (gc.both_valid_rows + gc.dropoff_only_rows) AS exp_d,
                    SUM(f.recorded_trips) FILTER (WHERE d.is_nyc) AS act_d,
                    gc.both_valid_rows AS exp_b,
                    SUM(f.recorded_trips) FILTER (WHERE p.is_nyc AND d.is_nyc) AS act_b
                FROM gold.geo_coverage gc
                JOIN gold.fact_geo_monthly f
                  ON f.month_start = gc.month_start AND f.service_code = gc.service_code
                JOIN gold.dim_location p ON p.location_key = f.pickup_key
                JOIN gold.dim_location d ON d.location_key = f.dropoff_key
                WHERE gc.status = 'READY'
                GROUP BY gc.source_month, gc.service_code,
                         gc.both_valid_rows, gc.pickup_only_rows, gc.dropoff_only_rows
                HAVING (gc.both_valid_rows + gc.pickup_only_rows) <> SUM(f.recorded_trips) FILTER (WHERE p.is_nyc)
                    OR (gc.both_valid_rows + gc.dropoff_only_rows) <> SUM(f.recorded_trips) FILTER (WHERE d.is_nyc)
                    OR gc.both_valid_rows <> SUM(f.recorded_trips) FILTER (WHERE p.is_nyc AND d.is_nyc);
                """
            )
            bad_ep = cur.fetchall()
            assert not bad_ep, f"Gate 3 FAILED (P/D/B mismatch): {bad_ep}"
            print("[PASS] Gate 3: Mapped pickups (P), drop-offs (D), and pairs (B) match geo_coverage 100%.")

            # Find full released geo span for Gates 4 & 5
            cur.execute(
                """
                SELECT MIN(month_start),
                       (MAX(month_start) + INTERVAL '1 month - 1 day')::DATE
                FROM gold.fact_geo_monthly;
                """
            )
            min_dt, max_dt = cur.fetchone()

            # Gate 4: Citywide Borough Net Flow == 0, OD Matrix sum == B, Inter + Intra == B
            cur.execute("SELECT SUM(net_flow) FROM gold.geo_balance(%s, %s, 'borough');", (min_dt, max_dt))
            net_sum = cur.fetchone()[0]
            assert net_sum == 0, f"Gate 4 FAILED (Borough net flow sum != 0): {net_sum}"

            cur.execute(
                """
                SELECT nyc_pairs, inter_borough_trips + intra_borough_trips
                FROM gold.geo_summary(%s, %s)
                WHERE service_code = 'ALL';
                """,
                (min_dt, max_dt),
            )
            b_total, inter_plus_intra = cur.fetchone()
            assert b_total == inter_plus_intra, f"Gate 4 FAILED (Inter+Intra != B): {inter_plus_intra} vs {b_total}"

            cur.execute("SELECT SUM(recorded_trips) FROM gold.geo_borough_od(%s, %s);", (min_dt, max_dt))
            od_sum = cur.fetchone()[0]
            assert od_sum == b_total, f"Gate 4 FAILED (OD matrix sum != B): {od_sum} vs {b_total}"
            print(f"[PASS] Gate 4: Net flow sums to 0, OD matrix == B ({b_total:,}), Inter+Intra == B.")

            # Gate 5: Geographic shares sum to 100.0%
            cur.execute(
                "SELECT ABS(SUM(geo_share_pct) - 100.0) FROM gold.geo_endpoint_activity(%s, %s, 'pickup', 'borough');",
                (min_dt, max_dt),
            )
            share_err = cur.fetchone()[0]
            assert share_err is not None and share_err < 1e-6, f"Gate 5 FAILED (Share drift): {share_err}"
            print(f"[PASS] Gate 5: Borough geographic shares sum to 100.000000% (drift={share_err:.2e}).")

            # Gate 6: Exact January 2024 Ground-Truth Regression Check (if 2024-01 loaded)
            cur.execute(
                "SELECT COUNT(*) FROM gold.geo_coverage WHERE source_month = '2024-01' AND status = 'READY';"
            )
            if cur.fetchone()[0] == 4:
                cur.execute(
                    """
                    SELECT eligible_rows, mapped_pickups, mapped_dropoffs, nyc_pairs, inter_borough_trips
                    FROM gold.geo_summary('2024-01-01', '2024-01-31')
                    WHERE service_code = 'ALL';
                    """
                )
                got = cur.fetchone()
                expected = (23975201, 22944114, 22872829, 22042497, 4957687)
                assert got == expected, f"Gate 6 FAILED (Jan 2024 snapshot): got {got}, expected {expected}"

                cur.execute(
                    "SELECT borough, net_flow FROM gold.geo_balance('2024-01-01', '2024-01-31', 'borough');"
                )
                got_flows = dict(cur.fetchall())
                exp_flows = {
                    "Brooklyn": 122914,
                    "Bronx": 27355,
                    "Staten Island": 2515,
                    "Queens": -18183,
                    "Manhattan": -134601,
                }
                assert got_flows == exp_flows, f"Gate 6 FAILED (Jan 2024 net flows): got {got_flows}, expected {exp_flows}"
                print(
                    "[PASS] Gate 6: Jan 2024 EXACT ground-truth match "
                    "(23,975,201 N | 22,944,114 P | 22,872,829 D | 22,042,497 B | exact 5 borough net flows)."
                )
            else:
                print("[SKIP] Gate 6: 2024-01 not loaded yet.")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Build Page 2 Geographical Landscape Gold Mart.")
    parser.add_argument(
        "--month",
        nargs="+",
        help="Optional YYYY-MM month(s) to load (default: all READY months from gold.market_coverage)",
    )
    args = parser.parse_args()

    dim_rows, valid_ids, nyc_ids, lookup_version = load_taxi_zone_lookup()
    upsert_dim_location(dim_rows)

    released_months = fetch_page1_ready_months(args.month)
    if not released_months:
        raise SystemExit("No READY months found in gold.market_coverage. Run Page 1 Gold first.")

    print(
        f"\nBuilding Page 2 Gold Mart ({len(released_months)} month(s), lookup={lookup_version}): "
        f"{list(released_months.keys())[0]} .. {list(released_months.keys())[-1]}"
    )

    bucket = os.getenv("MINIO_BUCKET", "nyc-tlc")
    spark = get_spark_session("build_gold_geo_landscape")
    try:
        for ym, expected_eligible in released_months.items():
            print(f"\n--> Aggregating {ym}...")
            fact_rows, coverage_rows, all_ready = aggregate_one_month(
                spark=spark,
                bucket=bucket,
                ym=ym,
                expected_eligible=expected_eligible,
                valid_ids=valid_ids,
                nyc_ids=nyc_ids,
                lookup_version=lookup_version,
            )
            save_month_atomically(ym, fact_rows, coverage_rows, all_ready)
            spark.catalog.clearCache()
    finally:
        spark.stop()

    run_reconciliation_gates()


if __name__ == "__main__":
    main()
