"""
Standalone Sandbox Prototype — Page 5: Data Engineering Pipeline Control Panel (DUMMY DATA).

Pure Data Engineering observability & infrastructure control panel — zero
business/analytics metrics (no fares, tips, Flex Fare, CBD pricing, or pickup
coverage). Strictly isolated inside sandbox/: does NOT touch src/dashboard/,
Bronze, Silver, Gold, Airflow, PostgreSQL, or project_journal.md.

Run locally:
    streamlit run sandbox/mock_page5_pipeline_health.py --server.port 8508
"""

from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st


st.set_page_config(
    page_title="Data Engineering Control Panel (Mock Prototype)",
    page_icon="⚙️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
      .block-container { padding-top: 1.0rem; padding-bottom: 2.0rem; }
      div[data-testid="stMetric"] {
        background: rgba(148, 163, 184, 0.08);
        border: 1px solid rgba(148, 163, 184, 0.24);
        border-radius: 12px;
        padding: 0.72rem 0.90rem;
      }
      .status-pills {
        display: flex;
        gap: 0.45rem;
        align-items: center;
        flex-wrap: wrap;
        margin-top: 0.25rem;
      }
      .pill {
        display: inline-block;
        padding: 0.20rem 0.62rem;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 600;
        letter-spacing: 0.01em;
      }
      .pill-ok { background: #DCFCE7; color: #166534; border: 1px solid #86EFAC; }
      .pill-off { background: #FEE2E2; color: #991B1B; border: 1px solid #FCA5A5; }
      .pill-mock { background: #E0E7FF; color: #3730A3; border: 1px solid #C7D2FE; }
      .section-caption {
        font-size: 0.80rem;
        color: #64748B;
        margin-top: -0.35rem;
        margin-bottom: 0.40rem;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


SERVICES = ["YELLOW", "GREEN", "FHV", "HVFHV"]
SVC_LABEL = {"YELLOW": "Yellow", "GREEN": "Green", "FHV": "FHV", "HVFHV": "HVFHV"}
SVC_COLOR = {"YELLOW": "#F59E0B", "GREEN": "#10B981", "FHV": "#8B5CF6", "HVFHV": "#3B82F6"}
SILVER_TABLE = {"YELLOW": "yellow_trips", "GREEN": "green_trips", "FHV": "fhv_trips", "HVFHV": "hvfhv_trips"}


# ---------------------------------------------------------------------------
# Realistic Dummy Telemetry Generator (Mirrors Our Real Stack Footprint)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=300)
def generate_mock_telemetry(seed: int = 42):
    rng = np.random.default_rng(seed)

    months_24 = [f"{y}-{m:02d}" for y in (2024, 2025) for m in range(1, 13)]
    all_months = months_24 + ["2026-01"]  # Show 2026-01 as Bronze-only (Amber/Red demo!)

    base_mb = {"YELLOW": 58.0, "GREEN": 1.35, "FHV": 20.5, "HVFHV": 495.0}
    base_rows = {"YELLOW": 3_650_000, "GREEN": 52_000, "FHV": 1_780_000, "HVFHV": 20_100_000}

    bronze_rows = []
    control_rows = []
    mart_rows = []

    now = dt.datetime(2026, 12, 24, 23, 15, 0)
    for idx, ym in enumerate(all_months):
        y = int(ym[:4])
        m = int(ym[5:7])
        y_mult = 1.0 + (0.06 if y == 2025 else (0.08 if y == 2026 else 0.0))
        is_2026 = y == 2026

        for svc in SERVICES:
            prefix = "fhvhv" if svc == "HVFHV" else svc.lower()
            fname = f"{prefix}_tripdata_{ym}.parquet"
            size_mb = round(base_mb[svc] * y_mult * float(rng.normal(1.0, 0.05)), 2)
            lastmod = (dt.datetime(y, m, 28, 6, 15) + dt.timedelta(days=int(rng.integers(25, 42)))).strftime("%Y-%m-%d %H:%M UTC")
            bronze_rows.append({
                "service_code": svc,
                "year": y,
                "year_month": ym,
                "file_name": fname,
                "s3_key": f"bronze/trips/vehicle_type={svc.lower()}/year_month={ym}/{fname}",
                "size_mb": size_mb,
                "last_modified": lastmod,
            })

            raw_n = int(round(base_rows[svc] * y_mult * float(rng.normal(1.0, 0.04))))
            bad_pu = 0
            outside = int(rng.integers(1, 28)) if svc in ("YELLOW", "GREEN") else 0
            voids = 0
            elig = raw_n - bad_pu - outside - voids

            # Pipeline status realism:
            #   2024-01 & 2025-01 -> Bronze + Silver + ALL 4 Gold marts READY (score=3, Green)
            #   Other 2024-2025   -> Bronze + Silver + 3 Gold marts (Financial PENDING -> score=2, Amber)
            #   2026-01           -> Bronze only (Silver & Gold missing -> score=1, Red)
            has_silver = not is_2026
            has_mkt = not is_2026
            has_geo = not is_2026
            has_tmp = not is_2026
            has_fin = ym in ("2024-01", "2025-01")

            control_rows.append({
                "year": y,
                "year_month": ym,
                "service_code": svc,
                "bronze_mb": size_mb,
                "source_rows": raw_n,
                "bad_pickup_rows": bad_pu,
                "outside_month_rows": outside,
                "void_rows": voids,
                "eligible_rows": elig if has_silver else 0,
                "has_bronze": True,
                "has_silver": has_silver,
                "has_market": has_mkt,
                "has_geo": has_geo,
                "has_temporal": has_tmp,
                "has_financial": has_fin,
                "retention_pct": (100.0 * elig / raw_n) if (has_silver and raw_n > 0) else 0.0,
            })

        # Mart release matrix rows (month-level)
        if not is_2026:
            fin_ready = ym in ("2024-01", "2025-01")
            mart_rows.append({
                "year": y,
                "year_month": ym,
                "Market": "READY",
                "Market_ts": (now - dt.timedelta(days=1, hours=2)).strftime("%Y-%m-%d %H:%M"),
                "Geo": "READY",
                "Geo_ts": (now - dt.timedelta(hours=18)).strftime("%Y-%m-%d %H:%M"),
                "Temporal": "READY",
                "Temporal_ts": (now - dt.timedelta(hours=6)).strftime("%Y-%m-%d %H:%M"),
                "Financial": "READY" if fin_ready else "PENDING",
                "Financial_ts": (now - dt.timedelta(minutes=45)).strftime("%Y-%m-%d %H:%M") if fin_ready else "—",
            })
        else:
            mart_rows.append({
                "year": y,
                "year_month": ym,
                "Market": "MISSING", "Market_ts": "—",
                "Geo": "MISSING", "Geo_ts": "—",
                "Temporal": "MISSING", "Temporal_ts": "—",
                "Financial": "MISSING", "Financial_ts": "—",
            })

    bronze_df = pd.DataFrame(bronze_rows)
    control_df = pd.DataFrame(control_rows)
    mart_df = pd.DataFrame(mart_rows)

    # Silver Delta table health (data Parquet separate from _delta_log metadata)
    silver_health = pd.DataFrame([
        {"service_code": "HVFHV",  "table_name": "silver/hvfhv_trips",  "parquet_files": 144, "delta_log_files": 52, "delta_log_mb": 4.8,  "total_size_gb": 11.42},
        {"service_code": "YELLOW", "table_name": "silver/yellow_trips", "parquet_files": 48,  "delta_log_files": 50, "delta_log_mb": 2.4,  "total_size_gb": 1.62},
        {"service_code": "FHV",    "table_name": "silver/fhv_trips",    "parquet_files": 48,  "delta_log_files": 50, "delta_log_mb": 1.9,  "total_size_gb": 0.44},
        {"service_code": "GREEN",  "table_name": "silver/green_trips",  "parquet_files": 24,  "delta_log_files": 48, "delta_log_mb": 1.1,  "total_size_gb": 0.04},
    ])
    silver_health["avg_file_mb"] = (silver_health["total_size_gb"] * 1024.0 / silver_health["parquet_files"]).round(2)

    # PostgreSQL gold.* storage breakdown (mirrors actual pg_class measurements!)
    pg_gold_df = pd.DataFrame([
        {"object_name": "gold.fact_temporal_hourly",    "kind": "Table", "approx_rows": 9_677_933, "data_mb": 642.0, "index_mb": 418.0},
        {"object_name": "gold.fact_geo_monthly",        "kind": "Table", "approx_rows": 3_199_663, "data_mb": 208.0, "index_mb": 125.0},
        {"object_name": "gold.mv_temporal_hourly_city", "kind": "MV",    "approx_rows": 70_163,    "data_mb": 3.4,   "index_mb": 2.2},
        {"object_name": "gold.fact_financial_bins",     "kind": "Table", "approx_rows": 41_394,    "data_mb": 2.5,   "index_mb": 1.9},
        {"object_name": "gold.fact_market_daily",       "kind": "Table", "approx_rows": 2_924,     "data_mb": 0.25,  "index_mb": 0.19},
        {"object_name": "gold.fact_financial_monthly",  "kind": "Table", "approx_rows": 386,       "data_mb": 0.12,  "index_mb": 0.08},
        {"object_name": "gold.dim_date",                "kind": "Dim",   "approx_rows": 1_826,     "data_mb": 0.14,  "index_mb": 0.09},
        {"object_name": "gold.dim_location",            "kind": "Dim",   "approx_rows": 267,       "data_mb": 0.05,  "index_mb": 0.03},
        {"object_name": "gold.dim_service",             "kind": "Dim",   "approx_rows": 4,         "data_mb": 0.02,  "index_mb": 0.02},
        {"object_name": "gold.*_coverage (4 tables)",   "kind": "Audit", "approx_rows": 296,       "data_mb": 0.16,  "index_mb": 0.08},
    ])
    pg_gold_df["total_mb"] = (pg_gold_df["data_mb"] + pg_gold_df["index_mb"]).round(2)

    # Airflow DAGs, Runs, Task Instances & realistic logs
    dags_df = pd.DataFrame([
        {"dag_id": "nyc_tlc_monthly_etl", "schedule": "0 6 5 * *", "is_paused": False, "file_loc": "dags/nyc_tlc_monthly_etl.py"},
        {"dag_id": "nyc_tlc_gold_refresh", "schedule": "@manual",  "is_paused": True,  "file_loc": "dags/nyc_tlc_gold_refresh.py"},
    ])
    dag_runs_df = pd.DataFrame([
        {"dag_id": "nyc_tlc_monthly_etl", "run_id": "scheduled__2025-12-05T06:00:00", "state": "success", "start": "2025-12-05 06:00:04", "duration_sec": 412},
        {"dag_id": "nyc_tlc_monthly_etl", "run_id": "scheduled__2025-11-05T06:00:00", "state": "success", "start": "2025-11-05 06:00:02", "duration_sec": 398},
        {"dag_id": "nyc_tlc_monthly_etl", "run_id": "scheduled__2025-10-05T06:00:00", "state": "failed",  "start": "2025-10-05 06:00:03", "duration_sec": 185},
        {"dag_id": "nyc_tlc_monthly_etl", "run_id": "manual__2025-10-05T09:14:22",    "state": "success", "start": "2025-10-05 09:14:22", "duration_sec": 405},
        {"dag_id": "nyc_tlc_monthly_etl", "run_id": "scheduled__2025-09-05T06:00:00", "state": "success", "start": "2025-09-05 06:00:01", "duration_sec": 389},
        {"dag_id": "nyc_tlc_gold_refresh", "run_id": "manual__2025-12-24T17:10:00",   "state": "success", "start": "2025-12-24 17:10:00", "duration_sec": 624},
    ])

    ti_rows = []
    for r in dag_runs_df.itertuples(index=False):
        if r.dag_id == "nyc_tlc_monthly_etl":
            failed_run = r.state == "failed"
            tasks = [
                ("discover_tlc_urls",     12,  "success"),
                ("download_yellow",       44,  "success"),
                ("download_green",        6,   "success"),
                ("download_fhv",          28,  "success"),
                ("download_hvfhv",        195 if not failed_run else 95, "failed" if failed_run else "success"),
                ("verify_minio_checksum", 18,  "upstream_failed" if failed_run else "success"),
                ("build_silver_month",    102, "upstream_failed" if failed_run else "success"),
            ]
        else:
            tasks = [
                ("build_market_gold",     84,  "success"),
                ("build_geo_gold",        165, "success"),
                ("build_temporal_gold",   218, "success"),
                ("refresh_temporal_mv",   14,  "success"),
                ("run_reconciliation",    21,  "success"),
                ("analyze_gold_schema",   8,   "success"),
            ]
        for tid, dur, st_val in tasks:
            ti_rows.append({"dag_id": r.dag_id, "run_id": r.run_id, "task_id": tid, "try_number": 1, "duration_sec": dur, "state": st_val})
    task_instances_df = pd.DataFrame(ti_rows)

    return bronze_df, control_df, mart_df, silver_health, pg_gold_df, dags_df, dag_runs_df, task_instances_df


def build_dummy_log(dag_id: str, run_id: str, task_id: str, state: str, dur: int) -> str:
    ts_base = "2025-12-05T06:00:05"
    lines = [
        f"[{ts_base}.102+0000] {{taskinstance.py:1244}} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: {dag_id}.{task_id} {run_id} [{state}]>",
        f"[{ts_base}.118+0000] {{taskinstance.py:1491}} INFO - Starting attempt 1 of 2",
        f"[{ts_base}.245+0000] {{local_task_job_runner.py:120}} INFO - Running: ['airflow', 'tasks', 'run', '{dag_id}', '{task_id}', '{run_id}']",
        f"[{ts_base}.612+0000] {{logging_mixin.py:188}} INFO - [MINIO] Connected to http://minio:9000 bucket=nyc-tlc",
        f"[{ts_base}.904+0000] {{logging_mixin.py:188}} INFO - [TASK] Executing {task_id} for run_id={run_id}",
    ]
    if state == "failed":
        lines.extend([
            "[2025-10-05T06:02:11.441+0000] {logging_mixin.py:188} WARNING - HTTP 503 received from CloudFront CDN (attempt 1/3); retrying in 5s...",
            "[2025-10-05T06:02:39.812+0000] {taskinstance.py:2905} ERROR - Task failed with exception: ReadTimeoutError('Connection timed out after 30s')",
            "[2025-10-05T06:02:39.899+0000] {taskinstance.py:1206} INFO - Marking task as FAILED.",
        ])
    elif state == "upstream_failed":
        lines.append("[2025-10-05T06:02:40.104+0000] {taskinstance.py:1206} INFO - Skipping task due to upstream failure in download_hvfhv.")
    else:
        lines.extend([
            f"[{ts_base}.991+0000] {{logging_mixin.py:188}} INFO - [CHECK] Row count & schema validation PASSED (elapsed={dur}s)",
            f"[{ts_base}.998+0000] {{taskinstance.py:1206}} INFO - Marking task as SUCCESS. dag_id={dag_id}, task_id={task_id}, run_id={run_id}",
        ])
    return "\n".join(lines)


def fmt_int(val: float | int) -> str:
    return f"{int(round(float(val))):,}"


def fmt_compact(val: float | int) -> str:
    av = abs(float(val))
    if av >= 1_000_000_000:
        return f"{av / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{av / 1_000:.1f}K"
    return f"{av:.0f}"


def fmt_gb_mb(mb: float) -> str:
    if mb >= 1024:
        return f"{mb / 1024.0:.2f} GB"
    return f"{mb:.1f} MB"


# ---------------------------------------------------------------------------
# Load Telemetry & Sidebar Simulation Toggle
# ---------------------------------------------------------------------------
bronze_df, control_df, mart_df, silver_health, pg_gold_df, dags_df, dag_runs_df, task_instances_df = generate_mock_telemetry(seed=42)

with st.sidebar:
    st.markdown("### Control Panel Prototype")
    sim_airflow_off = st.toggle(
        "Simulate Airflow Offline / No Runs",
        value=False,
        key="p5_sim_af_off",
        help="Tests the graceful fallback view when Airflow metadata DB is unreachable or empty.",
    )
    st.info("Pure sandbox mock with realistic dummy telemetry. Zero DB, MinIO, or Airflow connections.")


# ---------------------------------------------------------------------------
# Header Bar: Title, Status Badges, Year Filter & Refresh Button
# ---------------------------------------------------------------------------
h_left, h_mid, h_yr, h_btn = st.columns([2.2, 1.55, 0.95, 0.72], vertical_alignment="bottom")
with h_left:
    st.title("⚙️ Data Engineering Control Panel")
with h_mid:
    af_pill = '<span class="pill pill-off">🔴 Airflow</span>' if sim_airflow_off else '<span class="pill pill-ok">🟢 Airflow</span>'
    st.markdown(
        '<div class="status-pills">'
        '<span class="pill pill-ok">🟢 MinIO</span>'
        '<span class="pill pill-ok">🟢 Postgres Gold</span>'
        f'{af_pill}'
        '<span class="pill pill-mock">MOCK DATA</span>'
        '</div>',
        unsafe_allow_html=True,
    )
with h_yr:
    years_avail = ["All"] + [str(y) for y in sorted(bronze_df["year"].unique().tolist())]
    year_filter = st.segmented_control("Year", options=years_avail, default="All", selection_mode="single", key="p5_year") or "All"
with h_btn:
    if st.button("🔄 Refresh Telemetry", width="stretch"):
        st.cache_data.clear()
        st.rerun()

# Apply Year filter cleanly
if year_filter == "All":
    b_filt = bronze_df.copy()
    c_filt = control_df.copy()
    m_filt = mart_df.copy()
    yr_scale = 1.0
else:
    yf = int(year_filter)
    b_filt = bronze_df[bronze_df["year"] == yf].copy()
    c_filt = control_df[control_df["year"] == yf].copy()
    m_filt = mart_df[mart_df["year"] == yf].copy()
    yr_scale = max(float(c_filt["has_silver"].sum()) / max(float(control_df["has_silver"].sum()), 1.0), 0.05)

st.markdown("")


# ---------------------------------------------------------------------------
# Row 1 — 4 Scale-Down KPI Cards
# ---------------------------------------------------------------------------
n_years = b_filt["year"].nunique()
n_months = b_filt["year_month"].nunique()
n_files = len(b_filt)
bronze_mb = float(b_filt["size_mb"].sum())
bronze_gb = bronze_mb / 1024.0
raw_rows = int(c_filt["source_rows"].sum())

silver_gb = float(silver_health["total_size_gb"].sum()) * yr_scale
silver_mb = silver_gb * 1024.0
elig_rows = int(c_filt["eligible_rows"].sum())
quar_rows = int(c_filt["bad_pickup_rows"].sum() + c_filt["outside_month_rows"].sum() + c_filt["void_rows"].sum())
quar_pct = (100.0 * quar_rows / max(raw_rows, 1)) if elig_rows > 0 else 0.0

gold_mb = float(pg_gold_df["total_mb"].sum()) * yr_scale
red_pct = 100.0 * (1.0 - gold_mb / max(bronze_mb, 1e-6))
smaller_x = bronze_mb / max(gold_mb, 1e-6)

k1, k2, k3, k4 = st.columns(4)
with k1:
    st.metric("Ingested Coverage", f"{n_months} mo · {n_years} yr", f"{n_files} Bronze Parquet files", delta_color="off")
with k2:
    st.metric("Bronze Raw Size", f"{bronze_gb:.2f} GB", f"{fmt_compact(raw_rows)} raw source rows", delta_color="off")
with k3:
    st.metric("Silver Delta Size", f"{silver_gb:.2f} GB", f"{fmt_compact(elig_rows)} eligible · {quar_pct:.4f}% quar.", delta_color="off")
with k4:
    st.metric("Gold Postgres Size", fmt_gb_mb(gold_mb), f"{red_pct:.1f}% reduction · {smaller_x:.1f}× smaller", delta_color="off")


# ---------------------------------------------------------------------------
# Row 2 (50% / 50%) — Storage Reduction Funnel & Row-Count Compression
# ---------------------------------------------------------------------------
st.markdown("---")
r2_left, r2_right = st.columns(2, gap="medium")

with r2_left:
    st.markdown("#### Storage Reduction Funnel (Bronze → Silver → Gold)")
    st.markdown('<div class="section-caption">Physical storage footprint across Medallion layers (GB)</div>', unsafe_allow_html=True)

    fig_fun = go.Figure(go.Funnel(
        y=["Bronze (Raw Parquet)", "Silver (Delta Parquet)", "Gold (PostgreSQL + Indexes)"],
        x=[bronze_gb, silver_gb, gold_mb / 1024.0],
        textinfo="value+percent initial",
        texttemplate="%{value:.2f} GB<br>(%{percentInitial:.1%})",
        marker={"color": ["#92400E", "#64748B", "#CA8A04"]},
        connector={"line": {"color": "rgba(148,163,184,0.35)", "width": 1.5}},
    ))
    fig_fun.update_layout(
        height=300, margin={"l": 10, "r": 16, "t": 12, "b": 12},
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_fun, width="stretch")

def fmt_multiplier(ratio: float) -> str:
    """Format compression ratio cleanly (e.g., 211,000× or 70×)."""
    if ratio >= 10:
        return f"{ratio:,.0f}×"
    return f"{ratio:,.1f}×"


def render_gold_compression_scorecard(
    total_silver_rows: int,
    gold_storage_df: pd.DataFrame,
    name_col: str = "object_name",
    rows_col: str = "approx_rows",
    single_year_selected: bool = False,
) -> None:
    """
    Replaces the log-scale row chart with a readable Data Engineering Scorecard
    showing each Gold mart's target grain, row count, compression multiplier,
    and % of Silver rows eliminated.
    """
    st.markdown("**Gold Mart Row Compression Scorecard**")

    if total_silver_rows <= 0 or gold_storage_df.empty:
        st.info("Waiting for Silver and Gold metadata to compute compression ratios.")
        return

    # Map bare table_name (strip optional 'gold.' prefix) -> row count from pg_class
    row_lookup = dict(
        zip(
            gold_storage_df[name_col].astype(str).str.replace(r"^gold\.", "", regex=True),
            gold_storage_df[rows_col].fillna(0).astype(int),
        )
    )

    # Base fact tables per Gold mart (excludes MVs/coverage tables to avoid double-counting)
    marts = [
        ("Page 1 · Market", "Date × Service", ["fact_market_daily"]),
        ("Page 4 · Financial", "Month × Boro × Tier + $0.50 Bins", ["fact_financial_monthly", "fact_financial_bins"]),
        ("Page 2 · Geography", "Month × OD Zone Pair", ["fact_geo_monthly"]),
        ("Page 3 · Temporal", "Date × Hour × Pickup Zone", ["fact_temporal_hourly"]),
    ]

    records = []
    total_gold_rows = 0
    for mart_name, grain, tables in marts:
        gold_rows = sum(row_lookup.get(t, 0) for t in tables)
        total_gold_rows += gold_rows
        if gold_rows > 0:
            ratio = total_silver_rows / gold_rows
            eliminated_pct = max(0.0, min(100.0, (1.0 - gold_rows / total_silver_rows) * 100.0))
            ratio_label = f"{fmt_multiplier(ratio)} smaller"
        else:
            eliminated_pct = 0.0
            ratio_label = "N/A"

        records.append(
            {
                "Gold Mart": mart_name,
                "Target Grain": grain,
                "Gold Rows": gold_rows,
                "Compression": ratio_label,
                "Rows Eliminated": round(eliminated_pct, 2),
            }
        )

    scorecard_df = pd.DataFrame(records).sort_values("Gold Rows", ascending=True)
    overall_elim = max(0.0, (1.0 - total_gold_rows / total_silver_rows) * 100.0)

    scope_note = " *(PostgreSQL `pg_class` counts reflect full loaded warehouse totals.)*" if single_year_selected else ""
    st.caption(
        f"**{total_silver_rows:,.0f}** Silver trips compressed into **{total_gold_rows:,.0f}** "
        f"combined Gold fact rows (**{overall_elim:.2f}%** fewer rows to scan across all 4 marts).{scope_note}"
    )

    st.dataframe(
        scorecard_df,
        width="stretch",
        hide_index=True,
        height=215,
        column_config={
            "Gold Mart": st.column_config.TextColumn("Gold Mart", width="medium"),
            "Target Grain": st.column_config.TextColumn("Target Grain", width="medium"),
            "Gold Rows": st.column_config.NumberColumn("Gold Rows", format="%,d"),
            "Compression": st.column_config.TextColumn("Compression", width="small"),
            "Rows Eliminated": st.column_config.ProgressColumn(
                "Rows Eliminated",
                format="%.2f%%",
                min_value=0.0,
                max_value=100.0,
            ),
        },
    )


with r2_right:
    with st.container(border=True):
        all_time_silver_rows = int(control_df["eligible_rows"].sum())
        render_gold_compression_scorecard(
            total_silver_rows=all_time_silver_rows,
            gold_storage_df=pg_gold_df,
            single_year_selected=(year_filter != "All"),
        )


# ---------------------------------------------------------------------------
# Row 3 (Full-Width) — Ingestion Inventory Matrix
# ---------------------------------------------------------------------------
st.markdown("---")
st.markdown("#### Ingestion Inventory Matrix (Bronze + Silver + 4 Gold Marts)")
st.markdown(
    '<div class="section-caption">🟢 <b>Complete</b> (Bronze + Silver + All 4 Gold) &nbsp;·&nbsp; '
    '🟡 <b>Partial</b> (Bronze + Silver + subset of Gold) &nbsp;·&nbsp; '
    '🔴 <b>Bronze Only / Missing</b></div>',
    unsafe_allow_html=True,
)

ym_cols = sorted(c_filt["year_month"].unique().tolist())
z_inv = np.zeros((len(SERVICES), len(ym_cols)), dtype=float)
hov_inv = [["" for _ in ym_cols] for _ in SERVICES]
c_lookup = {(r.service_code, r.year_month): r for r in c_filt.itertuples(index=False)}

for si, svc in enumerate(SERVICES):
    for mi, ym in enumerate(ym_cols):
        r = c_lookup.get((svc, ym))
        if r is None:
            z_inv[si, mi] = 0
            hov_inv[si][mi] = f"<b>{svc} · {ym}</b><br>Status: MISSING"
        else:
            gold_cnt = sum([r.has_market, r.has_geo, r.has_temporal, r.has_financial])
            if r.has_bronze and r.has_silver and gold_cnt == 4:
                z_inv[si, mi] = 3
                st_txt = "COMPLETE (4/4 Gold)"
            elif r.has_bronze and r.has_silver:
                z_inv[si, mi] = 2
                st_txt = f"PARTIAL ({gold_cnt}/4 Gold)"
            else:
                z_inv[si, mi] = 1
                st_txt = "BRONZE ONLY"
            hov_inv[si][mi] = (
                f"<b>{SVC_LABEL[svc]} · {ym}</b><br>"
                f"Status: {st_txt}<br>"
                f"Bronze: {r.bronze_mb:.2f} MB ({fmt_int(r.source_rows)} raw)<br>"
                f"Silver: {fmt_int(r.eligible_rows)} eligible<br>"
                f"Gold: Mkt={'✓' if r.has_market else '—'} · Geo={'✓' if r.has_geo else '—'} · "
                f"Tmp={'✓' if r.has_temporal else '—'} · Fin={'✓' if r.has_financial else '—'}"
            )

fig_inv = go.Figure(go.Heatmap(
    z=z_inv,
    x=ym_cols,
    y=[SVC_LABEL[s] for s in SERVICES],
    zmin=1, zmax=3,
    colorscale=[[0.0, "#EF4444"], [0.5, "#F59E0B"], [1.0, "#22C55E"]],
    showscale=False,
    xgap=3, ygap=3,
    hovertext=hov_inv,
    hovertemplate="%{hovertext}<extra></extra>",
))
fig_inv.update_layout(
    height=210, margin={"l": 10, "r": 10, "t": 12, "b": 28},
    xaxis={"tickangle": -35}, yaxis={"autorange": "reversed"},
    plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
)
st.plotly_chart(fig_inv, width="stretch")


# ---------------------------------------------------------------------------
# Row 4 (4 Full-Width Tabs) — Detailed Engineering Reports
# ---------------------------------------------------------------------------
st.markdown("---")
tab_b, tab_s, tab_g, tab_a = st.tabs([
    "🥉 Bronze Report",
    "🥈 Silver Report",
    "🥇 Gold Report",
    "🔄 Airflow & Logs",
])

with tab_b:
    bc1, bc2 = st.columns(2, gap="medium")
    with bc1:
        b_by_svc = b_filt.groupby("service_code", as_index=False)["size_mb"].sum().sort_values("size_mb", ascending=False)
        fig_bs = go.Figure(go.Bar(
            x=[SVC_LABEL[s] for s in b_by_svc["service_code"]],
            y=b_by_svc["size_mb"] / 1024.0,
            marker_color=[SVC_COLOR[s] for s in b_by_svc["service_code"]],
            text=[f"{v/1024:.2f} GB" for v in b_by_svc["size_mb"]], textposition="outside",
            hovertemplate="<b>%{x}</b><br>%{y:.2f} GB<extra></extra>",
        ))
        fig_bs.update_layout(
            title="Bronze Storage by Service (GB)", height=260,
            margin={"l": 10, "r": 10, "t": 36, "b": 16},
            yaxis={"title": "GB", "gridcolor": "rgba(148,163,184,0.22)"},
            plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_bs, width="stretch")

    with bc2:
        b_by_mo = b_filt.groupby("year_month", as_index=False)["size_mb"].sum().sort_values("year_month")
        fig_bm = go.Figure(go.Bar(
            x=b_by_mo["year_month"], y=b_by_mo["size_mb"],
            marker_color="#92400E",
            hovertemplate="<b>%{x}</b><br>%{y:,.1f} MB<extra></extra>",
        ))
        fig_bm.update_layout(
            title="Monthly Bronze Volume (MB)", height=260,
            margin={"l": 10, "r": 10, "t": 36, "b": 28},
            xaxis={"tickangle": -35},
            yaxis={"title": "MB", "gridcolor": "rgba(148,163,184,0.22)"},
            plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_bm, width="stretch")

    search_q = st.text_input("Search Bronze Files (service, YYYY-MM, or filename)", value="", key="p5_b_search")
    inv_tbl = b_filt[["service_code", "year_month", "file_name", "size_mb", "last_modified"]].copy()
    if search_q.strip():
        sq = search_q.strip().lower()
        inv_tbl = inv_tbl[
            inv_tbl["service_code"].str.lower().str.contains(sq)
            | inv_tbl["year_month"].str.lower().str.contains(sq)
            | inv_tbl["file_name"].str.lower().str.contains(sq)
        ]
    st.dataframe(
        inv_tbl.sort_values(["year_month", "service_code"], ascending=[False, True]),
        hide_index=True, width="stretch", height=250,
    )

with tab_s:
    st.markdown("**Silver Delta Lake Table Health (`_delta_log` tracked separately from Parquet data)**")
    sh = silver_health.merge(
        c_filt.groupby("service_code", as_index=False)["eligible_rows"].sum(),
        on="service_code", how="left",
    )
    sh_disp = pd.DataFrame({
        "table_name": sh["table_name"],
        "parquet_files": sh["parquet_files"],
        "delta_log_files": sh["delta_log_files"],
        "delta_log_mb": sh["delta_log_mb"],
        "avg_file_mb": sh["avg_file_mb"],
        "total_size_gb": sh["total_size_gb"],
        "eligible_rows": sh["eligible_rows"].map(fmt_int),
    })
    st.dataframe(sh_disp, hide_index=True, width="stretch")

    st.markdown("**Bronze → Silver Quarantine Report (by Service & Year)**")
    q_src = c_filt[c_filt["has_silver"]].copy()
    if q_src.empty:
        st.info("No Silver partitions built for the selected year.")
    else:
        q_tbl = q_src.groupby(["year", "service_code"], as_index=False)[
            ["source_rows", "bad_pickup_rows", "outside_month_rows", "void_rows", "eligible_rows"]
        ].sum()
        q_tbl["retention_pct"] = (100.0 * q_tbl["eligible_rows"] / q_tbl["source_rows"]).map(lambda v: f"{v:.4f}%")
        st.dataframe(q_tbl.sort_values(["year", "service_code"]), hide_index=True, width="stretch")

with tab_g:
    gl, gr = st.columns([0.52, 0.48], gap="medium")
    with gl:
        pg_sorted = pg_gold_df.sort_values("total_mb", ascending=True)
        fig_pg = go.Figure()
        fig_pg.add_trace(go.Bar(
            name="Data MB", y=pg_sorted["object_name"], x=pg_sorted["data_mb"],
            orientation="h", marker_color="#3B82F6",
            hovertemplate="<b>%{y}</b><br>Data: %{x:.2f} MB<extra></extra>",
        ))
        fig_pg.add_trace(go.Bar(
            name="Index MB", y=pg_sorted["object_name"], x=pg_sorted["index_mb"],
            orientation="h", marker_color="#F59E0B",
            hovertemplate="<b>%{y}</b><br>Index: %{x:.2f} MB<extra></extra>",
        ))
        fig_pg.update_layout(
            barmode="stack", title="PostgreSQL gold.* Storage (Data vs. Index MB)",
            height=340, margin={"l": 10, "r": 10, "t": 38, "b": 16},
            xaxis={"title": "MB", "gridcolor": "rgba(148,163,184,0.22)"},
            legend={"orientation": "h", "yanchor": "bottom", "y": 1.01, "xanchor": "left", "x": 0},
            plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_pg, width="stretch")

    with gr:
        st.markdown("**PostgreSQL `gold.*` Storage Breakdown**")
        st.dataframe(pg_gold_df[["object_name", "kind", "approx_rows", "data_mb", "index_mb", "total_mb"]], hide_index=True, width="stretch", height=300)

    st.markdown("**4-Mart Release Status Matrix & Last `processed_at` Timestamp**")
    st.dataframe(
        m_filt[["year_month", "Market", "Market_ts", "Geo", "Geo_ts", "Temporal", "Temporal_ts", "Financial", "Financial_ts"]]
        .sort_values("year_month", ascending=False),
        hide_index=True, width="stretch", height=240,
    )

with tab_a:
    if sim_airflow_off:
        st.warning("Airflow metadata DB unreachable or no DAG runs recorded yet.", icon="⚠️")
        st.markdown("**DAG Files Found in `dags/`**")
        st.dataframe(dags_df[["dag_id", "schedule", "file_loc"]], hide_index=True, width="stretch")
    else:
        tot_runs = len(dag_runs_df)
        ok_runs = int((dag_runs_df["state"] == "success").sum())
        avg_dur = float(dag_runs_df["duration_sec"].mean())

        a1, a2, a3, a4 = st.columns(4)
        a1.metric("Total DAGs", str(len(dags_df)), "1 active · 1 paused", delta_color="off")
        a2.metric("Total Runs", str(tot_runs), f"{ok_runs} success · {tot_runs - ok_runs} failed", delta_color="off")
        a3.metric("Success Rate %", f"{100.0 * ok_runs / tot_runs:.1f}%", "Recent runs", delta_color="off")
        a4.metric("Avg Duration", f"{avg_dur:.0f}s", f"{avg_dur / 60:.1f} min", delta_color="off")

        st.markdown("**Recent DAG Runs**")
        st.dataframe(dag_runs_df, hide_index=True, width="stretch")

        st.markdown("**Task Duration & Log Viewer**")
        lc1, lc2, lc3 = st.columns(3)
        with lc1:
            sel_dag = st.selectbox("DAG", options=dags_df["dag_id"].tolist(), key="p5_af_dag")
        run_opts = dag_runs_df[dag_runs_df["dag_id"] == sel_dag]["run_id"].tolist()
        with lc2:
            sel_run = st.selectbox("Run ID", options=run_opts, key="p5_af_run")
        ti_sub = task_instances_df[(task_instances_df["dag_id"] == sel_dag) & (task_instances_df["run_id"] == sel_run)]
        with lc3:
            sel_task = st.selectbox("Task ID", options=ti_sub["task_id"].tolist(), key="p5_af_task")

        fig_ti = go.Figure(go.Bar(
            x=ti_sub["task_id"], y=ti_sub["duration_sec"],
            marker_color=["#22C55E" if s == "success" else ("#EF4444" if s == "failed" else "#94A3B8") for s in ti_sub["state"]],
            text=[f"{d}s" for d in ti_sub["duration_sec"]], textposition="outside",
            hovertemplate="<b>%{x}</b><br>Duration: %{y}s<extra></extra>",
        ))
        fig_ti.update_layout(
            title=f"Task Durations — {sel_run}", height=225,
            margin={"l": 10, "r": 10, "t": 34, "b": 20},
            yaxis={"title": "Seconds", "gridcolor": "rgba(148,163,184,0.22)"},
            plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_ti, width="stretch")

        sel_ti = ti_sub[ti_sub["task_id"] == sel_task].iloc[0]
        with st.container(border=True):
            st.caption(f"Log tail (dummy preview): `logs/dag_id={sel_dag}/run_id={sel_run}/task_id={sel_task}/attempt={int(sel_ti['try_number'])}.log`")
            st.code(build_dummy_log(sel_dag, sel_run, sel_task, str(sel_ti["state"]), int(sel_ti["duration_sec"])), language="log")
