import argparse
import io
import os
from datetime import date, datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import Column, DataFrame, functions as F

from src.spark_jobs.spark_session import get_spark_session


SERVICES = {"YELLOW": "yellow_trips", "GREEN": "green_trips", "FHV": "fhv_trips", "HVFHV": "hvfhv_trips"}
CBD_LAUNCH = "2025-01-05"


def get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("ANALYTICS_PG_HOST", os.getenv("POSTGRES_HOST", "postgres")),
        port=int(os.getenv("ANALYTICS_PG_PORT", os.getenv("POSTGRES_PORT", "5432"))),
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user=os.getenv("ANALYTICS_PG_USER", os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv("ANALYTICS_PG_PASSWORD", os.getenv("POSTGRES_PASSWORD", "airflow")),
    )


def load_pg_context(target_months: list[str] | None) -> tuple[dict[str, list[int]], dict[str, dict[str, int]]]:
    """Fetch NYC borough location IDs from Page 2 and READY months from Page 1."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT borough, location_key FROM gold.dim_location WHERE is_nyc = TRUE;")
            boro_ids: dict[str, list[int]] = {}
            for boro, loc_id in cur.fetchall():
                boro_ids.setdefault(boro, []).append(int(loc_id))

            cur.execute(
                "SELECT source_month, service_code, eligible_rows FROM gold.market_coverage WHERE status = 'READY';"
            )
            by_month: dict[str, dict[str, int]] = {}
            for ym, svc, elig in cur.fetchall():
                by_month.setdefault(ym, {})[svc] = int(elig)
    finally:
        conn.close()

    ready = {ym: s for ym, s in by_month.items() if set(s) == set(SERVICES)}
    if target_months:
        missing = [m for m in target_months if m not in ready]
        if missing:
            raise SystemExit(f"Month(s) not READY in gold.market_coverage: {missing}")
        ready = {m: ready[m] for m in sorted(target_months)}
    return boro_ids, dict(sorted(ready.items()))


def cents(col_name: str) -> Column:
    return F.round(F.col(col_name) * F.lit(100.0)).cast("bigint")


def bin_50c(col_expr: Column, cap_cents: int) -> Column:
    return F.least((F.floor(col_expr / F.lit(50.0)).cast("int") * F.lit(50)), F.lit(cap_cents))


def enrich_service(spark, bucket: str, ym: str, svc: str, boro_ids: dict[str, list[int]]) -> DataFrame:
    """Read pruned Silver columns and apply our locked 2024-2025 financial eligibility rules."""
    is_hvfhv = svc == "HVFHV"
    has_airport = svc in ("YELLOW", "HVFHV")
    cols = [
        "pickup_date", "pickup_datetime", "dropoff_datetime", "pu_location_id",
        "trip_distance_miles", "fare_amount", "tolls_amount",
        "congestion_surcharge", "cbd_congestion_fee", "tip_amount",
    ]
    cols += ["bcf_amount", "sales_tax", "airport_fee", "driver_pay"] if is_hvfhv else (
        ["payment_type", "extra", "mta_tax", "improvement_surcharge", "total_amount"]
        + (["airport_fee"] if has_airport else [])
    )

    df = (
        spark.read.format("delta")
        .load(f"s3a://{bucket}/silver/{SERVICES[svc]}")
        .filter(F.col("year_month") == ym)
        .select(*cols)
    )

    # Map pickup zone -> 5 NYC boroughs or 'Outside / Unmapped'
    boro_expr = F.lit("Outside / Unmapped")
    for boro, ids in boro_ids.items():
        boro_expr = F.when(F.col("pu_location_id").isin(ids), F.lit(boro)).otherwise(boro_expr)

    dur_sec = (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")).cast("bigint")
    dist_ok = F.col("trip_distance_miles").isNotNull() & (F.col("trip_distance_miles") > 0) & (F.col("trip_distance_miles") <= 200)
    dur_ok = dur_sec.isNotNull() & (dur_sec > 0) & (dur_sec <= 21600)
    tier = (
        F.when(~dist_ok, "UNCLASSIFIED")
        .when(F.col("trip_distance_miles") < 2.0, "SHORT_HOP")
        .when(F.col("trip_distance_miles") < 5.0, "CROSS_TOWN")
        .when(F.col("trip_distance_miles") < 10.0, "OUTER_BORO")
        .otherwise("AIRPORT_LONG")
    )

    fare_c, tip_c, tolls_c = cents("fare_amount"), cents("tip_amount"), cents("tolls_amount")
    nys_c, cbd_c = cents("congestion_surcharge"), cents("cbd_congestion_fee")
    air_c = cents("airport_fee") if has_airport else F.lit(0).cast("bigint")
    in_cbd = F.col("pickup_date") >= F.lit(CBD_LAUNCH)

    if is_hvfhv:
        bcf_c, tax_c, pay_c = cents("bcf_amount"), cents("sales_tax"), cents("driver_pay")
        pay_ok_paytype, pay_group = F.lit(True), F.lit("IN_APP")
        missing = fare_c.isNull() | tolls_c.isNull() | bcf_c.isNull() | tax_c.isNull() | nys_c.isNull() | air_c.isNull() | tip_c.isNull() | (in_cbd & cbd_c.isNull())
        pre_tip_c = fare_c + tolls_c + bcf_c + tax_c + nys_c + air_c + F.when(in_cbd, cbd_c).otherwise(0)
        taxes_bcf_c, tolls_air_c = bcf_c + tax_c, tolls_c + air_c
        gap_flag, tip_pay_ok = F.lit(False), F.lit(True)
        pay_ok, neg_pay = pay_c.isNotNull() & (pay_c >= 0), pay_c.isNotNull() & (pay_c < 0)
    else:
        total_c, pay_c = cents("total_amount"), F.lit(None).cast("bigint")
        pay_ok_paytype = F.col("payment_type").isin(0, 1, 2) | F.col("payment_type").isNull()
        pay_group = (
            F.when(F.col("payment_type") == 1, "CARD")
            .when(F.col("payment_type") == 2, "CASH")
            .when(F.col("payment_type").isin(0) | F.col("payment_type").isNull(), "FLEX_EHAIL")
            .otherwise("EXCLUDED")
        )
        missing = fare_c.isNull() | total_c.isNull() | tip_c.isNull()
        pre_tip_c = total_c - tip_c
        taxes_bcf_c, tolls_air_c = F.lit(0).cast("bigint"), F.lit(0).cast("bigint")
        comp_sum = (
            F.coalesce(fare_c, F.lit(0)) + F.coalesce(cents("extra"), F.lit(0)) + F.coalesce(cents("mta_tax"), F.lit(0))
            + F.coalesce(cents("improvement_surcharge"), F.lit(0)) + F.coalesce(tolls_c, F.lit(0))
            + F.coalesce(nys_c, F.lit(0)) + F.coalesce(air_c, F.lit(0)) + F.coalesce(cbd_c, F.lit(0))
        )
        gap_flag, tip_pay_ok = F.abs(comp_sum - pre_tip_c) > 0, F.col("payment_type") == 1
        pay_ok, neg_pay = F.lit(False), F.lit(False)

    status = (
        F.when(~pay_ok_paytype, "PAYMENT_EXCLUDED")
        .when(missing, "MISSING_AMOUNT")
        .when((pre_tip_c <= 0) | (tip_c < 0), "INVALID_AMOUNT")
        .otherwise("CHARGE_OK")
    )
    c_ok = status == "CHARGE_OK"

    return df.select(
        boro_expr.alias("pickup_borough"), pay_group.alias("payment_group"), tier.alias("trip_tier"),
        status.alias("charge_status"), c_ok.alias("c_ok"), (c_ok & tip_pay_ok).alias("t_ok"),
        pay_ok.alias("p_ok"), neg_pay.alias("neg_pay"), dist_ok.alias("dist_ok"), dur_ok.alias("dur_ok"),
        in_cbd.alias("in_cbd"), gap_flag.alias("gap_flag"),
        F.col("trip_distance_miles").cast("double").alias("miles"), dur_sec.alias("dur_sec"),
        fare_c.alias("fare_c"), pre_tip_c.alias("pre_tip_c"), tip_c.alias("tip_c"),
        taxes_bcf_c.alias("taxes_bcf_c"), tolls_air_c.alias("tolls_air_c"),
        nys_c.alias("nys_c"), cbd_c.alias("cbd_c"), pay_c.alias("pay_c"),
    )


def build_month(spark, bucket: str, ym: str, expected: dict[str, int], boro_ids: dict[str, list[int]]):
    """Aggregate one month into (monthly_rows, bin_rows, coverage_rows, all_ready)."""
    y, m = map(int, ym.split("-"))
    ms, now_utc = date(y, m, 1), datetime.now(timezone.utc)
    monthly_rows, bin_rows, cov_rows, all_ready = [], [], [], True

    # 1. Standard FHV -> Strictly UNSUPPORTED (never $0 fares)
    fhv_n = spark.read.format("delta").load(f"s3a://{bucket}/silver/fhv_trips").filter(F.col("year_month") == ym).count()
    fhv_ok = fhv_n == expected["FHV"]
    all_ready &= fhv_ok
    cov_rows.append((
        ym, ms, "FHV", fhv_n, fhv_n, 0, 0, 0, 0, 0, 0, 0, 0, 0, None,
        "READY" if fhv_ok else "BLOCKED", None if fhv_ok else f"FHV {fhv_n} != {expected['FHV']}", now_utc,
    ))
    print(f"    [{'READY' if fhv_ok else 'BLOCKED'}] {ym} FHV    | N={fhv_n:>10,} | UNSUPPORTED")

    # 2. Supported Services: YELLOW, GREEN, HVFHV
    for svc in ("YELLOW", "GREEN", "HVFHV"):
        df = enrich_service(spark, bucket, ym, svc, boro_ids)
        c_ok, t_ok, p_ok = F.col("c_ok"), F.col("t_ok"), F.col("p_ok")
        nys_k = c_ok & F.col("nys_c").isNotNull()
        cbd_a = c_ok & F.col("in_cbd") & F.col("cbd_c").isNotNull()
        p_rate = p_ok & F.col("dist_ok") & F.col("dur_ok")
        p_fare = p_ok & (F.col("fare_c") > 0)

        # Pass A: 1-row 5-way coverage & audit check
        c = df.agg(
            F.count("*").alias("n"),
            F.sum((F.col("charge_status") == "PAYMENT_EXCLUDED").cast("bigint")).alias("pay_excl"),
            F.sum((F.col("charge_status") == "MISSING_AMOUNT").cast("bigint")).alias("miss_amt"),
            F.sum((F.col("charge_status") == "INVALID_AMOUNT").cast("bigint")).alias("inv_amt"),
            F.sum(c_ok.cast("bigint")).alias("chg"),
            F.sum(p_ok.cast("bigint")).alias("pay"),
            F.sum((p_ok & (F.col("pay_c") == 0)).cast("bigint")).alias("z_pay"),
            F.sum(F.col("neg_pay").cast("bigint")).alias("n_pay"),
            F.sum((c_ok & F.col("gap_flag")).cast("bigint")).alias("gaps"),
            F.sum(((~F.col("in_cbd")) & (F.col("cbd_c") > 0)).cast("bigint")).alias("pre_cbd"),
            F.sum(F.when(c_ok, F.col("pre_tip_c")).otherwise(0)).alias("pre_sum"),
        ).first()

        svc_ok = int(c["n"]) == expected[svc]
        all_ready &= svc_ok
        cov_rows.append((
            ym, ms, svc, int(c["n"]), 0, int(c["pay_excl"] or 0), int(c["miss_amt"] or 0),
            int(c["inv_amt"] or 0), int(c["chg"] or 0), int(c["pay"] or 0), int(c["z_pay"] or 0),
            int(c["n_pay"] or 0), int(c["gaps"] or 0), int(c["pre_cbd"] or 0), int(c["pre_sum"] or 0),
            "READY" if svc_ok else "BLOCKED", None if svc_ok else f"{svc} {c['n']} != {expected[svc]}", now_utc,
        ))

        # Pass B: Direct Spark aggregation for fact_financial_monthly (zero Python dict merging)
        m_rows = (
            df.filter(c_ok | p_ok)
            .groupBy("pickup_borough", "payment_group", "trip_tier")
            .agg(
                F.sum(c_ok.cast("bigint")),
                F.sum(F.when(c_ok, F.col("pre_tip_c")).otherwise(0)),
                F.sum(F.when(c_ok, F.col("fare_c")).otherwise(0)),
                F.sum(F.when(c_ok, F.col("taxes_bcf_c")).otherwise(0)),
                F.sum(F.when(c_ok, F.col("tolls_air_c")).otherwise(0)),
                F.sum(nys_k.cast("bigint")),
                F.sum((nys_k & (F.col("nys_c") > 0)).cast("bigint")),
                F.sum(F.when(nys_k & (F.col("nys_c") > 0), F.col("nys_c")).otherwise(0)),
                F.sum(cbd_a.cast("bigint")),
                F.sum((cbd_a & (F.col("cbd_c") > 0)).cast("bigint")),
                F.sum(F.when(cbd_a & (F.col("cbd_c") > 0), F.col("cbd_c")).otherwise(0)),
                F.sum(F.when(c_ok & F.col("dist_ok"), F.col("pre_tip_c")).otherwise(0)),
                F.sum(F.when(c_ok & F.col("dist_ok"), F.col("miles")).otherwise(0.0)),
                F.sum((t_ok & (F.col("tip_c") > 0)).cast("bigint")),
                F.sum(F.when(t_ok, F.col("tip_c")).otherwise(0)),
                F.sum(p_ok.cast("bigint")),
                F.sum(F.when(p_ok, F.col("pay_c")).otherwise(0)),
                F.sum(F.when(p_rate, F.col("pay_c")).otherwise(0)),
                F.sum(F.when(p_rate, F.col("miles")).otherwise(0.0)),
                F.sum(F.when(p_rate, F.col("dur_sec")).otherwise(0)),
                F.sum(F.when(p_fare, F.col("pay_c")).otherwise(0)),
                F.sum(F.when(p_fare, F.col("fare_c")).otherwise(0)),
            )
            .collect()
        )
        for r in m_rows:
            monthly_rows.append((ms, svc, *r))

        # Pass C: $0.50 Price Bins for true re-aggregated Medians & Q1-Q3
        bins_df = (
            df.filter(c_ok)
            .select("pickup_borough", "trip_tier", F.lit("PRE_TIP").alias("m"), bin_50c(F.col("pre_tip_c"), 25000).alias("b"))
            .unionAll(
                df.filter(t_ok & (F.col("tip_c") > 0))
                .select("pickup_borough", F.lit("ALL").alias("trip_tier"), F.lit("POS_TIP").alias("m"), bin_50c(F.col("tip_c"), 10000).alias("b"))
            )
        )
        if svc == "HVFHV":
            bins_df = bins_df.unionAll(
                df.filter(p_ok)
                .select("pickup_borough", "trip_tier", F.lit("DRIVER_PAY").alias("m"), bin_50c(F.col("pay_c"), 25000).alias("b"))
            )
        b_rows = bins_df.groupBy("pickup_borough", "trip_tier", "m", "b").count().collect()
        for r in b_rows:
            bin_rows.append((ms, svc, r[0], r[1], r[2], int(r[3]), int(r[4])))

        print(
            f"    [{'READY' if svc_ok else 'BLOCKED'}] {ym} {svc:<6} | N={int(c['n']):>10,} | "
            f"charge_ok={int(c['chg']):>10,} | pre_tip=${int(c['pre_sum'])/100:>13,.2f} | bins={len(b_rows):,}"
        )

    return monthly_rows, bin_rows, cov_rows, all_ready


def copy_rows(cur, table: str, rows: list[tuple]) -> None:
    buf = io.StringIO()
    for r in rows:
        vals = [
            v.isoformat() if isinstance(v, date) else (f"{v:.6f}" if isinstance(v, float) else str(0 if v is None else v))
            for v in r
        ]
        buf.write(",".join(vals) + "\n")
    buf.seek(0)
    cur.copy_expert(f"COPY {table} FROM STDIN WITH (FORMAT csv);", buf)


def save_month(ym: str, monthly_rows: list[tuple], bin_rows: list[tuple], cov_rows: list[tuple], all_ready: bool) -> None:
    y, m = map(int, ym.split("-"))
    ms = date(y, m, 1)
    conn = get_pg_connection()
    try:
        with conn, conn.cursor() as cur:
            cur.execute("DELETE FROM gold.financial_coverage WHERE source_month = %s;", (ym,))
            execute_values(cur, "INSERT INTO gold.financial_coverage VALUES %s;", cov_rows)
            if all_ready:
                cur.execute("DELETE FROM gold.fact_financial_monthly WHERE month_start = %s;", (ms,))
                cur.execute("DELETE FROM gold.fact_financial_bins WHERE month_start = %s;", (ms,))
                copy_rows(cur, "gold.fact_financial_monthly", monthly_rows)
                copy_rows(cur, "gold.fact_financial_bins", bin_rows)
        print(f"    --> Committed {ym} ({len(monthly_rows):,} fact rows, {len(bin_rows):,} bin rows).")
    finally:
        conn.close()


def run_gates() -> None:
    """Run 4 crisp reconciliation gates and print the loaded month summary."""
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            print("\n=== Running 4 Automated Page 4 Reconciliation Gates ===")

            # Gate 1: 5-way coverage matches Page 1 fact_market_daily 100%
            cur.execute("""
                WITH p1 AS (
                    SELECT d.month_start, f.service_code, SUM(f.recorded_trips) AS p1_n
                    FROM gold.fact_market_daily f JOIN gold.dim_date d ON d.pickup_date = f.pickup_date
                    GROUP BY 1, 2
                )
                SELECT fc.source_month, fc.service_code FROM gold.financial_coverage fc
                LEFT JOIN p1 ON p1.month_start = fc.month_start AND p1.service_code = fc.service_code
                WHERE fc.status = 'READY' AND (
                    fc.silver_rows IS DISTINCT FROM p1.p1_n
                    OR fc.silver_rows <> fc.unsupported_rows + fc.payment_excluded_rows
                       + fc.missing_amount_rows + fc.invalid_amount_rows + fc.charge_rows
                );
            """)
            assert not cur.fetchall(), "Gate 1 FAILED: Coverage vs Page 1 mismatch"
            print("[PASS] Gate 1: 5-way coverage matches Page 1 fact_market_daily 100% (all 4 services).")

            # Gate 2: Monthly fact, $0.50 bin sums, and HVFHV bill identity match coverage 100%
            cur.execute("""
                WITH f AS (
                    SELECT month_start, service_code, SUM(charge_trips) AS chg, SUM(pre_tip_cents) AS pre,
                           SUM(pos_tip_trips) AS ptip, SUM(pay_trips) AS pay,
                           SUM(fare_cents + taxes_bcf_cents + tolls_airport_cents + nys_pos_cents + cbd_pos_cents) AS comp
                    FROM gold.fact_financial_monthly GROUP BY 1, 2
                ), b AS (
                    SELECT month_start, service_code,
                           COALESCE(SUM(trip_count) FILTER (WHERE metric_type = 'PRE_TIP'), 0) AS b_pre,
                           COALESCE(SUM(trip_count) FILTER (WHERE metric_type = 'POS_TIP'), 0) AS b_tip,
                           COALESCE(SUM(trip_count) FILTER (WHERE metric_type = 'DRIVER_PAY'), 0) AS b_pay
                    FROM gold.fact_financial_bins GROUP BY 1, 2
                )
                SELECT fc.source_month, fc.service_code FROM gold.financial_coverage fc
                JOIN f ON f.month_start = fc.month_start AND f.service_code = fc.service_code
                JOIN b ON b.month_start = fc.month_start AND b.service_code = fc.service_code
                WHERE fc.status = 'READY' AND fc.service_code <> 'FHV'
                  AND (fc.charge_rows <> f.chg OR fc.charge_rows <> b.b_pre OR fc.pre_tip_sum_cents <> f.pre
                       OR f.ptip <> b.b_tip OR fc.pay_rows <> f.pay OR fc.pay_rows <> b.b_pay
                       OR (fc.service_code = 'HVFHV' AND f.pre <> f.comp));
            """)
            assert not cur.fetchall(), "Gate 2 FAILED: Fact / Bin / HVFHV bill mismatch"
            print("[PASS] Gate 2: Fact sums, $0.50 bin counts, and HVFHV bill identity match 100%.")

            # Gate 3: CBD launch boundary (0 in 2024; >0 in 2025+) & Standard FHV strictly UNSUPPORTED
            cur.execute("""
                SELECT
                    (SELECT COUNT(*) FROM gold.fact_financial_monthly WHERE month_start < DATE '2025-01-01' AND (cbd_app_trips > 0 OR cbd_pos_cents > 0)),
                    (SELECT COUNT(*) FROM gold.fact_financial_monthly WHERE service_code = 'FHV'),
                    (SELECT COUNT(*) FROM gold.fact_financial_bins WHERE service_code = 'FHV');
            """)
            assert cur.fetchone() == (0, 0, 0), "Gate 3 FAILED: CBD 2024 or FHV leak"
            print("[PASS] Gate 3: Zero CBD in 2024; Standard FHV strictly UNSUPPORTED (0 fabricated rows).")

            # Gate 4: 2024-01 exact total + summary printout
            cur.execute("SELECT SUM(silver_rows) FROM gold.financial_coverage WHERE source_month = '2024-01';")
            j24 = cur.fetchone()[0]
            if j24 is not None:
                assert int(j24) == 23975201, f"Gate 4 FAILED: 2024-01 total {j24} != 23,975,201"
                print("[PASS] Gate 4: 2024-01 exact 4-service Silver total verified (23,975,201).")

            print("\nMonth    Service   Charge Trips   Pre-Tip ($M)   Flex%   CBD Inc%   CBD ($M)")
            cur.execute("""
                SELECT TO_CHAR(month_start, 'YYYY-MM'), service_code, SUM(charge_trips),
                       ROUND(SUM(pre_tip_cents) / 1e8, 2),
                       ROUND(100.0 * SUM(charge_trips) FILTER (WHERE payment_group = 'FLEX_EHAIL') / NULLIF(SUM(charge_trips), 0), 2),
                       ROUND(100.0 * SUM(cbd_pos_trips) / NULLIF(SUM(cbd_app_trips), 0), 2),
                       ROUND(SUM(cbd_pos_cents) / 1e8, 2)
                FROM gold.fact_financial_monthly GROUP BY 1, 2 ORDER BY 1, 2;
            """)
            for ym, svc, n, musd, flx, cbd_p, cbd_m in cur.fetchall():
                print(f"{ym:<8} {svc:<7} {n:>13,} {musd:>13,.2f} {(f'{flx:.2f}%' if flx is not None else 'N/A'):>7} {(f'{cbd_p:.2f}%' if cbd_p is not None else 'N/A'):>10} {cbd_m:>10,.2f}")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Build lean Page 4 Financial Landscape Gold Mart.")
    parser.add_argument("--month", nargs="+", help="Optional YYYY-MM month(s) (default: all READY months)")
    args = parser.parse_args()

    boro_ids, ready = load_pg_context(args.month)
    spark = get_spark_session("build_gold_financial_landscape")
    try:
        for ym, exp in ready.items():
            print(f"\n--> Aggregating {ym}...")
            m_rows, b_rows, c_rows, ok = build_month(spark, os.getenv("MINIO_BUCKET", "nyc-tlc"), ym, exp, boro_ids)
            save_month(ym, m_rows, b_rows, c_rows, ok)
            spark.catalog.clearCache()
    finally:
        spark.stop()
    run_gates()


if __name__ == "__main__":
    main()
