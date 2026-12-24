"""
Live Page 3: NYC Temporal Landscape (Backed by PostgreSQL nyc_mobility.gold.*).

Run locally:
    streamlit run src/dashboard/page3_temporal_landscape.py --server.port 8505
"""

from __future__ import annotations

import calendar
import datetime as dt
import sys
from pathlib import Path

# Ensure repo root is importable when Streamlit runs this script directly
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.db import (
    fetch_dim_location,
    fetch_temporal_coverage,
    fetch_temporal_daily_series,
    fetch_temporal_hourly_series,
    fetch_temporal_pickup_coverage,
)


st.set_page_config(
    page_title="NYC Temporal Landscape",
    page_icon="🕒",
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
        padding: 0.70rem 0.88rem;
      }
      .status-line {
        font-size: 0.82rem;
        color: #64748B;
        margin: -0.25rem 0 0.65rem 0;
        padding-bottom: 0.35rem;
        border-bottom: 1px solid rgba(148, 163, 184, 0.20);
      }
      .section-caption {
        font-size: 0.80rem;
        color: #64748B;
        margin-top: -0.35rem;
        margin-bottom: 0.35rem;
      }
      .mini-summary {
        font-size: 0.82rem;
        color: #334155;
        line-height: 1.45;
        margin-bottom: 0.45rem;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
ALL_SERVICES = ("HVFHV", "YELLOW", "FHV", "GREEN")
SERVICE_META = {
    "HVFHV": {"name": "HVFHV", "full": "High-Volume FHV (Uber/Lyft)", "color": "#3B82F6"},
    "YELLOW": {"name": "Yellow Taxi", "full": "Yellow Taxi", "color": "#F59E0B"},
    "FHV": {"name": "Standard FHV", "full": "Standard FHV", "color": "#8B5CF6"},
    "GREEN": {"name": "Green Taxi", "full": "Green Taxi", "color": "#10B981"},
}
SERVICE_FILTER_MAP: dict[str, tuple[str, ...]] = {
    "All 4 Services": ALL_SERVICES,
    "Excl. Standard FHV": ("HVFHV", "YELLOW", "GREEN"),
    "HVFHV": ("HVFHV",),
    "Yellow Taxi": ("YELLOW",),
    "Standard FHV": ("FHV",),
    "Green Taxi": ("GREEN",),
}
GEO_SQL_MAP = {
    "All Recorded Pickups": "all",
    "Mapped NYC Only": "nyc",
    "Borough": "borough",
    "Taxi Zone": "zone",
}

WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
WEEKDAY_SHORT = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
MONTH_NAMES = {
    1: "Jan", 2: "Feb", 3: "Mar", 4: "Apr", 5: "May", 6: "Jun",
    7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec",
}
YEAR_PALETTE = ["#94A3B8", "#3B82F6", "#0F766E", "#EA580C", "#8B5CF6", "#DC2626"]
NYC_BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def fmt_int(val: float | int) -> str:
    return f"{int(round(float(val))):,}"


def fmt_compact(val: float | int, signed: bool = False) -> str:
    v = float(val)
    sign = ("+" if v > 0 else ("-" if v < 0 else "")) if signed else ("-" if v < 0 else "")
    av = abs(v)
    if av >= 1_000_000_000:
        return f"{sign}{av / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{sign}{av / 1_000:.1f}K"
    return f"{sign}{av:.0f}"


def month_bounds(year: int, month: int) -> tuple[dt.date, dt.date]:
    return dt.date(year, month, 1), dt.date(year, month, calendar.monthrange(year, month)[1])


def quarter_bounds(year: int, quarter: int) -> tuple[dt.date, dt.date]:
    sm, em = quarter * 3 - 2, quarter * 3
    return dt.date(year, sm, 1), dt.date(year, em, calendar.monthrange(year, em)[1])


def compute_daily_anomalies(daily_df: pd.DataFrame, min_released_date: dt.date) -> pd.DataFrame:
    """
    For every normal date d: look back across d-56..d-7 (preceding 8 calendar weeks)
    for the same ISO weekday, normal clock days only, >= min_released_date.
    Require >= 4 comparable prior dates; otherwise mark 'Unavailable'.
    """
    if daily_df.empty:
        return daily_df.assign(
            baseline_median=np.nan, ref_count=0, trip_diff=np.nan, deviation_pct=np.nan, status="Unavailable"
        )

    out = daily_df.copy()
    out["recorded_trips"] = out["recorded_trips"].astype(float)
    actual_map = dict(zip(out["pickup_date"], out["recorded_trips"]))
    clock_map = dict(zip(out["pickup_date"], out["clock_day"]))

    baselines, ref_counts, diffs, devs, statuses = [], [], [], [], []
    for r in out.itertuples(index=False):
        d = r.pickup_date
        if r.clock_day != "NORMAL":
            baselines.append(np.nan)
            ref_counts.append(0)
            diffs.append(np.nan)
            devs.append(np.nan)
            statuses.append("DST Transition")
            continue

        refs = []
        for w in range(1, 9):
            ref_d = d - dt.timedelta(days=7 * w)
            if ref_d < min_released_date:
                continue
            if clock_map.get(ref_d) == "NORMAL" and ref_d in actual_map:
                refs.append(actual_map[ref_d])

        rc = len(refs)
        ref_counts.append(rc)
        if rc < 4:
            baselines.append(np.nan)
            diffs.append(np.nan)
            devs.append(np.nan)
            statuses.append("Unavailable")
            continue

        b_med = float(np.median(refs))
        act = float(r.recorded_trips)
        diff = act - b_med
        dev = (100.0 * diff / b_med) if b_med > 0 else np.nan
        baselines.append(b_med)
        diffs.append(diff)
        devs.append(dev)
        statuses.append("Scored" if pd.notna(dev) else "Unavailable")

    out["baseline_median"] = baselines
    out["ref_count"] = ref_counts
    out["trip_diff"] = diffs
    out["deviation_pct"] = devs
    out["status"] = statuses
    return out


# ---------------------------------------------------------------------------
# Load Live Gold Metadata & Dynamic Periods
# ---------------------------------------------------------------------------
cov_df = fetch_temporal_coverage()
dim_loc = fetch_dim_location()

if cov_df.empty or dim_loc.empty:
    st.error("No Page 3 Gold data found in `nyc_mobility.gold`. Run `build_temporal_landscape.py` first.")
    st.stop()

ready_counts = cov_df[cov_df["status"] == "READY"].groupby("source_month")["service_code"].nunique()
ready_months = sorted(ready_counts[ready_counts == 4].index.tolist())
if not ready_months:
    st.error("No months have all 4 services marked READY in `gold.temporal_coverage`.")
    st.stop()

ready_tuples = [(int(ym[:4]), int(ym[5:7])) for ym in ready_months]
ready_set = set(ready_tuples)
avail_years = sorted({y for y, _ in ready_tuples})
full_years = [y for y in avail_years if all((y, m) in ready_set for m in range(1, 13))]
all_start_dt = month_bounds(*ready_tuples[0])[0]
all_end_dt = month_bounds(*ready_tuples[-1])[1]
nyc_zones_df = dim_loc[dim_loc["is_nyc"]].sort_values(["borough", "zone_name", "location_key"]).copy()

q_recs = []
for y in avail_years:
    for q in (1, 2, 3, 4):
        if all((y, q * 3 - 2 + off) in ready_set for off in (0, 1, 2)):
            q_recs.append({"year": y, "quarter": q})
complete_quarters_df = pd.DataFrame(q_recs)

# Initialize session state cleanly before rendering widgets
if "p3l_time_view" not in st.session_state:
    st.session_state["p3l_time_view"] = "Monthly"
if "p3l_m_year" not in st.session_state:
    st.session_state["p3l_m_year"] = ready_tuples[-1][0]
if "p3l_m_num" not in st.session_state:
    st.session_state["p3l_m_num"] = ready_tuples[-1][1]
if "p3l_stat_mode" not in st.session_state:
    st.session_state["p3l_stat_mode"] = "Median"


def _load_jan_2024_preset() -> None:
    if (2024, 1) in ready_set:
        st.session_state["p3l_time_view"] = "Monthly"
        st.session_state["p3l_m_year"] = 2024
        st.session_state["p3l_m_num"] = 1
        st.session_state["p3l_insp_wd"] = "Monday"
        st.session_state["p3l_insp_hr"] = 1


# ---------------------------------------------------------------------------
# Header & Decluttered Single-Row Control Bar + Options Popover
# ---------------------------------------------------------------------------
st.title("NYC Temporal Landscape")

c_tv, c_per, c_svc, c_geo, c_opt = st.columns([1.25, 1.15, 0.95, 1.00, 0.55], vertical_alignment="bottom")

with c_tv:
    time_view = (
        st.segmented_control(
            "Time View",
            options=["All Time", "Yearly", "Quarterly", "Monthly"],
            selection_mode="single",
            key="p3l_time_view",
        )
        or "Monthly"
    )

with c_per:
    if time_view == "All Time":
        win_start, win_end = all_start_dt, all_end_dt
        period_label = f"All Time ({ready_months[0]} – {ready_months[-1]})"
        st.selectbox("Period", options=[f"{ready_months[0]} – {ready_months[-1]}"], index=0, disabled=True, key="p3l_all_span")
    elif time_view == "Yearly":
        default_y = full_years[-1] if full_years else avail_years[-1]
        sel_y = st.selectbox("Year", options=avail_years, index=avail_years.index(default_y), key="p3l_y_year")
        y_months = sorted(m for y, m in ready_tuples if y == sel_y)
        win_start = month_bounds(sel_y, y_months[0])[0]
        win_end = month_bounds(sel_y, y_months[-1])[1]
        period_label = f"{sel_y}" + (
            f" (YTD: {MONTH_NAMES[y_months[0]]}–{MONTH_NAMES[y_months[-1]]})"
            if len(y_months) < 12
            else " (Full Year)"
        )
    elif time_view == "Quarterly":
        qc1, qc2 = st.columns(2)
        q_years = sorted(complete_quarters_df["year"].unique().tolist())
        with qc1:
            sel_y = st.selectbox("Year", options=q_years, index=len(q_years) - 1, key="p3l_q_year")
        q_opts = sorted(complete_quarters_df[complete_quarters_df["year"] == sel_y]["quarter"].tolist())
        with qc2:
            sel_q = st.selectbox("Quarter", options=q_opts, index=len(q_opts) - 1, format_func=lambda q: f"Q{q}", key="p3l_q_num")
        win_start, win_end = quarter_bounds(sel_y, sel_q)
        period_label = f"{sel_y}-Q{sel_q}"
    else:  # Monthly
        mc1, mc2 = st.columns(2)
        with mc1:
            sel_y = st.selectbox("Year", options=avail_years, key="p3l_m_year")
        m_opts = sorted(m for y, m in ready_tuples if y == sel_y)
        if st.session_state["p3l_m_num"] not in m_opts:
            st.session_state["p3l_m_num"] = m_opts[-1]
        with mc2:
            sel_m = st.selectbox("Month", options=m_opts, format_func=lambda m: MONTH_NAMES[m], key="p3l_m_num")
        win_start, win_end = month_bounds(sel_y, sel_m)
        period_label = f"{MONTH_NAMES[sel_m]} {sel_y}"

with c_svc:
    svc_filter_label = st.selectbox(
        "Services",
        options=list(SERVICE_FILTER_MAP.keys()),
        index=0,
        key="p3l_svc_filter",
    )
active_services = SERVICE_FILTER_MAP[svc_filter_label]

with c_geo:
    geo_scope_label = st.selectbox(
        "Geography",
        options=list(GEO_SQL_MAP.keys()),
        index=0,
        key="p3l_geo_scope",
    )
sql_geo_scope = GEO_SQL_MAP[geo_scope_label]

with c_opt:
    with st.popover("⚙️ Options", width="stretch"):
        st.segmented_control(
            "Statistic",
            options=["Median", "Mean"],
            selection_mode="single",
            key="p3l_stat_mode",
        )
        st.divider()
        if (2024, 1) in ready_set:
            st.button(
                "Load Jan 2024 Preset (New Year's Spike Test)",
                on_click=_load_jan_2024_preset,
                width="stretch",
            )
            st.caption("Jumps to Jan 2024 & sets Slot Inspector to Monday 01:00.")
        st.caption(f"Database: `nyc_mobility.gold` · `{len(ready_months)}` released mo")

stat_mode = st.session_state.get("p3l_stat_mode") or "Median"

# Secondary compact row ONLY when Borough or Taxi Zone is chosen
sel_borough: str | None = None
sel_loc_key: int | None = None
sel_zone_label: str | None = None
if geo_scope_label in ("Borough", "Taxi Zone"):
    gc1, gc2, _ = st.columns([1.0, 1.4, 2.6])
    with gc1:
        sel_borough = st.selectbox("Borough", options=NYC_BOROUGHS, index=0, key="p3l_geo_boro")
    if geo_scope_label == "Taxi Zone" and sel_borough is not None:
        with gc2:
            z_sub = nyc_zones_df[nyc_zones_df["borough"] == sel_borough]
            z_labels = [f"{r.zone_name} ({int(r.location_key)})" for r in z_sub.itertuples(index=False)]
            z_keys = [int(r.location_key) for r in z_sub.itertuples(index=False)]
            sel_zone_label = st.selectbox("Taxi Zone", options=z_labels, index=0, key="p3l_geo_zone")
            sel_loc_key = z_keys[z_labels.index(sel_zone_label)]

geo_display = geo_scope_label
if geo_scope_label == "Borough" and sel_borough:
    geo_display = sel_borough
elif geo_scope_label == "Taxi Zone" and sel_zone_label:
    geo_display = sel_zone_label

# ---------------------------------------------------------------------------
# Fetch Live Gold Data (Citywide routes straight to mv_temporal_hourly_city!)
# ---------------------------------------------------------------------------
hourly_df = fetch_temporal_hourly_series(
    win_start,
    win_end,
    sql_geo_scope,
    sel_borough if sql_geo_scope == "borough" else None,
    sel_loc_key if sql_geo_scope == "zone" else None,
    active_services,
)
# Fetch ALL released daily rows so Seasonality + 8-week lookback baseline always have full history
daily_full_df = fetch_temporal_daily_series(
    all_start_dt,
    all_end_dt,
    sql_geo_scope,
    sel_borough if sql_geo_scope == "borough" else None,
    sel_loc_key if sql_geo_scope == "zone" else None,
    active_services,
)
pu_cov_df = fetch_temporal_pickup_coverage(win_start, win_end, active_services)

# Complete calendar slice for selected window (handles DST detection + zero-filling quiet zones)
win_cal = daily_full_df[
    (daily_full_df["pickup_date"] >= win_start) & (daily_full_df["pickup_date"] <= win_end)
].copy()
win_dst_dates = sorted(win_cal.loc[win_cal["clock_day"] != "NORMAL", "pickup_date"].tolist())
win_norm_cal = win_cal[win_cal["clock_day"] == "NORMAL"][["pickup_date", "iso_weekday", "day_type"]].copy()

# Zero-fill normal (pickup_date, pickup_hour) across all normal dates in window BEFORE Median/Mean!
normal_hourly_raw = hourly_df[hourly_df["clock_day"] == "NORMAL"].copy()
if not win_norm_cal.empty:
    full_grid = win_norm_cal.assign(_k=1).merge(
        pd.DataFrame({"pickup_hour": list(range(24)), "_k": 1}), on="_k"
    ).drop(columns="_k")
    if not normal_hourly_raw.empty:
        obs_sum = (
            normal_hourly_raw.groupby(["pickup_date", "pickup_hour"], as_index=False)["recorded_trips"]
            .sum()
        )
        obs_all = full_grid.merge(obs_sum, on=["pickup_date", "pickup_hour"], how="left")
        obs_all["recorded_trips"] = obs_all["recorded_trips"].fillna(0).astype(np.int64)
    else:
        obs_all = full_grid.assign(recorded_trips=np.int64(0))
else:
    obs_all = pd.DataFrame(columns=["pickup_date", "iso_weekday", "day_type", "pickup_hour", "recorded_trips"])

daily_norm = win_norm_cal.merge(
    obs_all.groupby("pickup_date", as_index=False)["recorded_trips"].sum(),
    on="pickup_date",
    how="left",
)
daily_norm["recorded_trips"] = daily_norm["recorded_trips"].fillna(0).astype(np.int64)

# Single muted status line
st.markdown(
    f'<div class="status-line">'
    f'Active: <b>{period_label}</b> · Statistic: <b>{stat_mode}</b> · Services: <b>{svc_filter_label}</b> · '
    f'Scope: <b>{geo_display}</b> · DST days excluded from 24h profiles: <b>{len(win_dst_dates)}</b> · LIVE GOLD'
    f'</div>',
    unsafe_allow_html=True,
)

# Inline amber warning ONLY when narrowed geo AND FHV active (uses live pickup_coverage_pct!)
if geo_scope_label != "All Recorded Pickups" and "FHV" in active_services:
    fhv_cov_rows = pu_cov_df[pu_cov_df["service_code"] == "FHV"]
    fhv_pct = float(fhv_cov_rows["pickup_coverage_pct"].iloc[0]) if not fhv_cov_rows.empty else 0.0
    st.warning(
        f"Standard FHV mapped pickup coverage is **{fhv_pct:.1f}%** citywide for {period_label} — missing pickups are never imputed.",
        icon="⚠️",
    )


# ---------------------------------------------------------------------------
# Row 1 — 4 Clean Snapshot KPI Cards
# ---------------------------------------------------------------------------
def agg_stat(series: pd.Series) -> float:
    return float(series.median() if stat_mode == "Median" else series.mean())


hr_stats = (
    obs_all.groupby("pickup_hour")["recorded_trips"]
    .agg(stat_val=agg_stat, mean_val="mean", median_val="median", sample_days="count")
    .reset_index()
    if not obs_all.empty
    else pd.DataFrame()
)
dow_stats = (
    daily_norm.groupby("iso_weekday")["recorded_trips"]
    .agg(stat_val=agg_stat, sample_days="count")
    .reset_index()
    if not daily_norm.empty
    else pd.DataFrame()
)

k1, k2, k3, k4 = st.columns(4)
with k1:
    if hr_stats.empty:
        st.metric("Peak Hour", "Unavailable", "No normal days")
    else:
        pk_row = hr_stats.loc[hr_stats["stat_val"].idxmax()]
        pk_h = int(pk_row["pickup_hour"])
        st.metric(
            f"Peak Hour ({stat_mode})",
            f"{pk_h:02d}:00–{pk_h:02d}:59",
            f"{fmt_compact(pk_row['stat_val'])} / hr · {int(pk_row['sample_days'])} days",
            delta_color="off",
        )
with k2:
    if dow_stats.empty:
        st.metric("Peak Day of Week", "Unavailable", "No normal days")
    else:
        pd_row = dow_stats.loc[dow_stats["stat_val"].idxmax()]
        st.metric(
            f"Peak Day of Week ({stat_mode})",
            WEEKDAY_NAMES[int(pd_row["iso_weekday"]) - 1],
            f"{fmt_compact(pd_row['stat_val'])} / day · {int(pd_row['sample_days'])} days",
            delta_color="off",
        )
with k3:
    if hr_stats.empty:
        st.metric("Peak-to-Trough Ratio", "Unavailable", "No normal days")
    else:
        hi = hr_stats.loc[hr_stats["stat_val"].idxmax()]
        lo = hr_stats.loc[hr_stats["stat_val"].idxmin()]
        if float(lo["stat_val"]) <= 0:
            st.metric("Peak-to-Trough Ratio", "Unavailable", "Trough hour is 0", delta_color="off")
        else:
            ratio = float(hi["stat_val"]) / float(lo["stat_val"])
            st.metric(
                "Peak-to-Trough Ratio",
                f"{ratio:.2f}×",
                f"{int(hi['pickup_hour']):02d}:00 vs {int(lo['pickup_hour']):02d}:00",
                delta_color="off",
            )
with k4:
    wd_vals = daily_norm[daily_norm["day_type"] == "WEEKDAY"]["recorded_trips"]
    we_vals = daily_norm[daily_norm["day_type"] == "WEEKEND"]["recorded_trips"]
    if wd_vals.empty or we_vals.empty or wd_vals.mean() <= 0:
        st.metric("Weekend vs. Weekday (Daily Means)", "Unavailable", "Missing day type", delta_color="off")
    else:
        wd_m, we_m = float(wd_vals.mean()), float(we_vals.mean())
        pct_diff = 100.0 * (we_m - wd_m) / wd_m
        st.metric(
            "Weekend vs. Weekday (Daily Means)",
            f"{pct_diff:+.1f}%",
            f"WE {fmt_compact(we_m)} vs WD {fmt_compact(wd_m)}",
            delta_color="off",
        )


# ---------------------------------------------------------------------------
# Row 2 (70% / 30% Hero Row) — Wide 7×24 Heatmap + Slim Slot Inspector
# ---------------------------------------------------------------------------
r2_left, r2_right = st.columns([0.70, 0.30], gap="medium")

cell_stats = (
    obs_all.groupby(["iso_weekday", "pickup_hour"])["recorded_trips"]
    .agg(mean_val="mean", median_val="median", sample_days="count")
    .reset_index()
    if not obs_all.empty
    else pd.DataFrame()
)
stat_key = "median_val" if stat_mode == "Median" else "mean_val"
cell_lookup = (
    {(int(r.iso_weekday), int(r.pickup_hour)): r for r in cell_stats.itertuples(index=False)}
    if not cell_stats.empty
    else {}
)

z_mat = np.full((7, 24), np.nan, dtype=float)
hover_mat = []
for wd_i in range(1, 8):
    row_h = []
    for hr in range(24):
        rec = cell_lookup.get((wd_i, hr))
        if rec is None:
            row_h.append(f"<b>{WEEKDAY_NAMES[wd_i - 1]} {hr:02d}:00–{hr:02d}:59</b><br>No normal-day samples")
        else:
            v = float(getattr(rec, stat_key))
            z_mat[wd_i - 1, hr] = v
            row_h.append(
                f"<b>{WEEKDAY_NAMES[wd_i - 1]} {hr:02d}:00–{hr:02d}:59</b><br>"
                f"{stat_mode}: <b>{fmt_int(v)}</b><br>"
                f"Mean: {fmt_int(rec.mean_val)} · Median: {fmt_int(rec.median_val)}<br>"
                f"Sample Days: {int(rec.sample_days)}"
            )
    hover_mat.append(row_h)

with r2_left:
    st.markdown(f"#### 7 × 24 Weekly Rhythm ({stat_mode})")
    st.markdown(
        '<div class="section-caption">Normal clock days only · Summed per (date, hour) before aggregating · Solid line separates Mon–Fri from Sat–Sun</div>',
        unsafe_allow_html=True,
    )
    fig_hm = go.Figure(
        go.Heatmap(
            z=z_mat,
            x=[f"{h:02d}" for h in range(24)],
            y=WEEKDAY_SHORT,
            colorscale="YlGnBu",
            hoverongaps=False,
            hovertext=hover_mat,
            hovertemplate="%{hovertext}<extra></extra>",
            colorbar={"title": {"text": stat_mode, "side": "top"}, "thickness": 12, "len": 0.90},
        )
    )
    fig_hm.add_hline(y=4.5, line_color="#334155", line_width=2.0, line_dash="solid")
    fig_hm.update_layout(
        height=395,
        margin={"l": 6, "r": 6, "t": 16, "b": 28},
        xaxis={"title": "Clock Hour (00–23)", "dtick": 1},
        yaxis={"autorange": "reversed"},
        plot_bgcolor="#F1F5F9",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_hm, width="stretch")

with r2_right:
    with st.container(border=True):
        st.markdown("##### Slot Inspector")

        if not cell_stats.empty:
            top3 = cell_stats.sort_values(stat_key, ascending=False).head(3)
            trough = cell_stats.sort_values(stat_key, ascending=True).iloc[0]
            top3_txt = " · ".join(
                f"{WEEKDAY_SHORT[int(r.iso_weekday) - 1]} {int(r.pickup_hour):02d}h ({fmt_compact(getattr(r, stat_key))})"
                for r in top3.itertuples(index=False)
            )
            trough_txt = (
                f"{WEEKDAY_SHORT[int(trough.iso_weekday) - 1]} {int(trough.pickup_hour):02d}h "
                f"({fmt_compact(getattr(trough, stat_key))})"
            )
            st.markdown(
                f'<div class="mini-summary"><b>Top 3:</b> {top3_txt}<br><b>Trough:</b> {trough_txt}</div>',
                unsafe_allow_html=True,
            )

        jan_in_win = any(d.month == 1 and d.day == 1 for d in win_cal["pickup_date"])
        hottest = cell_stats.loc[cell_stats[stat_key].idxmax()] if not cell_stats.empty else None
        if "p3l_insp_wd" not in st.session_state:
            st.session_state["p3l_insp_wd"] = (
                "Monday" if jan_in_win else (WEEKDAY_NAMES[int(hottest["iso_weekday"]) - 1] if hottest is not None else "Friday")
            )
        if "p3l_insp_hr" not in st.session_state:
            st.session_state["p3l_insp_hr"] = (
                1 if jan_in_win else (int(hottest["pickup_hour"]) if hottest is not None else 18)
            )

        ic1, ic2 = st.columns(2)
        with ic1:
            insp_wd_name = st.selectbox("Day", options=WEEKDAY_NAMES, key="p3l_insp_wd")
        with ic2:
            insp_hr = st.selectbox("Hour", options=list(range(24)), format_func=lambda h: f"{h:02d}:00", key="p3l_insp_hr")

        insp_wd = WEEKDAY_NAMES.index(insp_wd_name) + 1
        insp_rows = obs_all[
            (obs_all["iso_weekday"] == insp_wd) & (obs_all["pickup_hour"] == insp_hr)
        ].sort_values("recorded_trips", ascending=False)

        if insp_rows.empty:
            st.caption("No normal-day observations for this slot.")
        else:
            im = float(insp_rows["recorded_trips"].mean())
            imd = float(insp_rows["recorded_trips"].median())
            gap_pct = (100.0 * (im - imd) / imd) if imd > 0 else 0.0
            m1, m2 = st.columns(2)
            with m1:
                st.metric("Median", fmt_int(imd), f"{len(insp_rows)} days", delta_color="off")
            with m2:
                st.metric(
                    "Mean",
                    fmt_int(im),
                    f"{gap_pct:+.1f}% vs med",
                    delta_color="normal" if abs(gap_pct) >= 10 else "off",
                )

            insp_display = pd.DataFrame(
                {
                    "Date": insp_rows["pickup_date"].astype(str),
                    "Pickups": insp_rows["recorded_trips"].map(fmt_int),
                }
            )
            st.dataframe(insp_display, hide_index=True, width="stretch", height=168)


# ---------------------------------------------------------------------------
# Row 3 (100% Full-Width) — Unified 4-Service Hourly Profile Overlay
# ---------------------------------------------------------------------------
st.markdown("")
ph_title, ph_day, ph_met = st.columns([2.2, 1.05, 1.05], vertical_alignment="bottom")
with ph_title:
    st.markdown("#### Hourly Service Profiles (00–23)")
with ph_day:
    prof_day_slice = (
        st.segmented_control(
            "Day Slice",
            options=["All Days", "Weekdays", "Weekends"],
            default="All Days",
            selection_mode="single",
            key="p3l_prof_day",
            label_visibility="collapsed",
        )
        or "All Days"
    )
with ph_met:
    prof_metric = (
        st.segmented_control(
            "Profile Metric",
            options=["Hourly Share %", "Typical Pickups"],
            default="Hourly Share %",
            selection_mode="single",
            key="p3l_prof_metric",
            label_visibility="collapsed",
        )
        or "Hourly Share %"
    )

prof_cal = (
    win_norm_cal
    if prof_day_slice == "All Days"
    else (
        win_norm_cal[win_norm_cal["day_type"] == "WEEKDAY"]
        if prof_day_slice == "Weekdays"
        else win_norm_cal[win_norm_cal["day_type"] == "WEEKEND"]
    )
)
prof_raw = normal_hourly_raw[normal_hourly_raw["pickup_date"].isin(prof_cal["pickup_date"])]

fig_prof = go.Figure()
peak_notes = []
share_verify = []

for sc in active_services:
    meta = SERVICE_META[sc]
    sub_all = prof_raw[prof_raw["service_code"] == sc]
    if sub_all.empty or prof_cal.empty:
        continue

    hr_sum = sub_all.groupby("pickup_hour")["recorded_trips"].sum().reindex(range(24), fill_value=0).astype(float)
    tot_sum = float(hr_sum.sum())
    if tot_sum > 0:
        share_verify.append(float((100.0 * hr_sum / tot_sum).sum()))

    if prof_metric == "Hourly Share %":
        y_vals = (100.0 * hr_sum / tot_sum) if tot_sum > 0 else hr_sum * 0.0
        pk_h = int(y_vals.idxmax())
        peak_notes.append(f"**{meta['name']}:** `{pk_h:02d}:00` ({float(y_vals.loc[pk_h]):.1f}%)")
        hover_t = f"<b>{meta['full']}</b> ({prof_day_slice})<br>Hour: %{{x:02d}}:00<br>Share: %{{y:.2f}}%<extra></extra>"
    else:
        # Zero-fill across normal dates in day slice so Typical Pickups Median/Mean is unbiased
        svc_grid = prof_cal[["pickup_date"]].assign(_k=1).merge(
            pd.DataFrame({"pickup_hour": list(range(24)), "_k": 1}), on="_k"
        ).drop(columns="_k")
        svc_full = svc_grid.merge(
            sub_all[["pickup_date", "pickup_hour", "recorded_trips"]],
            on=["pickup_date", "pickup_hour"],
            how="left",
        )
        svc_full["recorded_trips"] = svc_full["recorded_trips"].fillna(0).astype(float)
        y_vals = svc_full.groupby("pickup_hour")["recorded_trips"].agg(agg_stat).reindex(range(24), fill_value=0.0)
        pk_h = int(y_vals.idxmax())
        peak_notes.append(f"**{meta['name']}:** `{pk_h:02d}:00` ({fmt_compact(float(y_vals.loc[pk_h]))}/hr)")
        hover_t = f"<b>{meta['full']}</b> ({prof_day_slice})<br>Hour: %{{x:02d}}:00<br>{stat_mode}: %{{y:,.0f}}<extra></extra>"

    fig_prof.add_trace(
        go.Scatter(
            x=list(range(24)),
            y=y_vals.to_numpy(),
            mode="lines+markers",
            name=meta["name"],
            line={"color": meta["color"], "width": 2.6},
            marker={"size": 5},
            hovertemplate=hover_t,
        )
    )

fig_prof.update_layout(
    height=330,
    margin={"l": 10, "r": 12, "t": 14, "b": 26},
    xaxis={
        "tickvals": list(range(24)),
        "ticktext": [f"{h:02d}" for h in range(24)],
        "title": "Clock Hour (00–23)",
        "gridcolor": "rgba(148,163,184,0.16)",
    },
    yaxis={
        "title": "Share of Service Pickups (%)" if prof_metric == "Hourly Share %" else f"{stat_mode} Pickups / Hour",
        "ticksuffix": "%" if prof_metric == "Hourly Share %" else "",
        "gridcolor": "rgba(148,163,184,0.22)",
    },
    legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0},
    hovermode="x unified",
    plot_bgcolor="rgba(0,0,0,0)",
    paper_bgcolor="rgba(0,0,0,0)",
)
st.plotly_chart(fig_prof, width="stretch")

if peak_notes:
    st.caption(f"Peak clock hour ({prof_day_slice}): " + " · ".join(peak_notes))


# ---------------------------------------------------------------------------
# Row 4 (100% Full-Width Tabs) — Secondary & Diagnostic Views
# ---------------------------------------------------------------------------
tab_cal, tab_seas, tab_chk = st.tabs([
    "📅 Daily Anomaly Calendar",
    "📈 Monthly Seasonality (YoY)",
    "✅ Math & DST Checks",
])

anomaly_full = compute_daily_anomalies(daily_full_df, all_start_dt)

with tab_cal:
    if time_view == "All Time":
        tc1, tc2 = st.columns([3.0, 0.9], vertical_alignment="bottom")
        with tc1:
            st.markdown('<div class="section-caption">Baseline = preceding 8 same-weekdays (normal days, min 4 refs) · <b>Gray</b> = Unavailable / DST Transition</div>', unsafe_allow_html=True)
        with tc2:
            cal_year = st.selectbox("Calendar Year", options=avail_years, index=len(avail_years) - 1, key="p3l_cal_year")
        cal_start, cal_end = max(dt.date(cal_year, 1, 1), all_start_dt), min(dt.date(cal_year, 12, 31), all_end_dt)
        cal_mode = "GITHUB"
    elif time_view == "Monthly":
        st.markdown(f'<div class="section-caption"><b>{period_label}</b> · Baseline = preceding 8 same-weekdays (normal days, min 4 refs) · <b>Gray</b> = Unavailable / DST Transition</div>', unsafe_allow_html=True)
        cal_start, cal_end = win_start, win_end
        cal_mode = "MONTH"
    else:
        st.markdown(f'<div class="section-caption"><b>{period_label}</b> · Baseline = preceding 8 same-weekdays (normal days, min 4 refs) · <b>Gray</b> = Unavailable / DST Transition</div>', unsafe_allow_html=True)
        cal_start, cal_end = win_start, win_end
        cal_mode = "GITHUB"

    cal_df = anomaly_full[(anomaly_full["pickup_date"] >= cal_start) & (anomaly_full["pickup_date"] <= cal_end)].copy()
    cal_lookup = {r.pickup_date: r for r in cal_df.itertuples(index=False)}

    def make_cal_hover(r) -> str:
        if r.status == "DST Transition":
            return (
                f"<b>{r.pickup_date} ({WEEKDAY_SHORT[r.iso_weekday - 1]})</b><br>"
                f"Status: DST Transition ({r.clock_day}) — excluded from baseline/scoring<br>"
                f"Actual Pickups: {fmt_int(r.recorded_trips)}"
            )
        if r.status == "Unavailable":
            return (
                f"<b>{r.pickup_date} ({WEEKDAY_SHORT[r.iso_weekday - 1]})</b><br>"
                f"Status: Unavailable ({int(r.ref_count)}/8 prior refs, need ≥ 4)<br>"
                f"Actual Pickups: {fmt_int(r.recorded_trips)}"
            )
        return (
            f"<b>{r.pickup_date} ({WEEKDAY_SHORT[r.iso_weekday - 1]})</b><br>"
            f"Actual Pickups: {fmt_int(r.recorded_trips)}<br>"
            f"Baseline Median: {fmt_int(r.baseline_median)} ({int(r.ref_count)}/8 refs)<br>"
            f"Signed Diff: {int(round(r.trip_diff)):+,d}<br>"
            f"% Deviation: <b>{r.deviation_pct:+.2f}%</b>"
        )

    fig_cal = go.Figure()
    if cal_mode == "MONTH":
        first_wd = cal_start.isoweekday() - 1
        n_days = (cal_end - cal_start).days + 1
        n_weeks = int(np.ceil((first_wd + n_days) / 7.0))

        z_dev = np.full((n_weeks, 7), np.nan, dtype=float)
        z_na = np.full((n_weeks, 7), np.nan, dtype=float)
        txt_grid = [["" for _ in range(7)] for _ in range(n_weeks)]
        hov_grid = [["" for _ in range(7)] for _ in range(n_weeks)]

        for day_i in range(n_days):
            d = cal_start + dt.timedelta(days=day_i)
            w_r, w_c = divmod(first_wd + day_i, 7)
            rec = cal_lookup.get(d)
            if rec is None:
                continue
            hov_grid[w_r][w_c] = make_cal_hover(rec)
            if rec.status == "Scored":
                z_dev[w_r, w_c] = float(rec.deviation_pct)
                txt_grid[w_r][w_c] = f"<b>{d.day}</b><br>{rec.deviation_pct:+.0f}%"
            elif rec.status == "DST Transition":
                z_na[w_r, w_c] = 1.0
                txt_grid[w_r][w_c] = f"<b>{d.day}</b><br>DST"
            else:
                z_na[w_r, w_c] = 1.0
                txt_grid[w_r][w_c] = f"<b>{d.day}</b><br>N/A"

        fig_cal.add_trace(
            go.Heatmap(
                z=z_na,
                x=WEEKDAY_SHORT,
                y=[f"Week {i + 1}" for i in range(n_weeks)],
                colorscale=[[0.0, "#CBD5E1"], [1.0, "#CBD5E1"]],
                showscale=False,
                hoverongaps=False,
                hovertext=hov_grid,
                hovertemplate="%{hovertext}<extra></extra>",
                xgap=4,
                ygap=4,
            )
        )
        fig_cal.add_trace(
            go.Heatmap(
                z=z_dev,
                x=WEEKDAY_SHORT,
                y=[f"Week {i + 1}" for i in range(n_weeks)],
                colorscale="RdBu",
                zmid=0.0,
                zmin=-35.0,
                zmax=35.0,
                hoverongaps=False,
                hovertext=hov_grid,
                hovertemplate="%{hovertext}<extra></extra>",
                text=txt_grid,
                texttemplate="%{text}",
                textfont={"size": 12, "color": "#0F172A"},
                colorbar={"title": {"text": "% Dev", "side": "top"}, "thickness": 14, "len": 0.90},
                xgap=4,
                ygap=4,
            )
        )
        for wr in range(n_weeks):
            for wc in range(7):
                if pd.notna(z_na[wr, wc]):
                    fig_cal.add_annotation(
                        x=WEEKDAY_SHORT[wc],
                        y=f"Week {wr + 1}",
                        text=txt_grid[wr][wc],
                        showarrow=False,
                        font={"size": 11, "color": "#334155"},
                    )
        fig_cal.update_layout(
            height=390,
            margin={"l": 10, "r": 10, "t": 24, "b": 12},
            xaxis={"side": "top"},
            yaxis={"autorange": "reversed"},
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
        )
    else:
        monday0 = cal_start - dt.timedelta(days=cal_start.isoweekday() - 1)
        last_sun = cal_end + dt.timedelta(days=7 - cal_end.isoweekday())
        n_weeks = ((last_sun - monday0).days + 1) // 7

        z_dev = np.full((7, n_weeks), np.nan, dtype=float)
        z_na = np.full((7, n_weeks), np.nan, dtype=float)
        hov_grid = [["" for _ in range(n_weeks)] for _ in range(7)]
        wk_labels = [(monday0 + dt.timedelta(days=7 * w)).strftime("%b %d") for w in range(n_weeks)]

        for r in cal_df.itertuples(index=False):
            d = r.pickup_date
            w_col = (d - monday0).days // 7
            w_row = d.isoweekday() - 1
            hov_grid[w_row][w_col] = make_cal_hover(r)
            if r.status == "Scored":
                z_dev[w_row, w_col] = float(r.deviation_pct)
            else:
                z_na[w_row, w_col] = 1.0

        fig_cal.add_trace(
            go.Heatmap(
                z=z_na,
                x=wk_labels,
                y=WEEKDAY_SHORT,
                colorscale=[[0.0, "#CBD5E1"], [1.0, "#CBD5E1"]],
                showscale=False,
                hoverongaps=False,
                hovertext=hov_grid,
                hovertemplate="%{hovertext}<extra></extra>",
                xgap=3,
                ygap=3,
            )
        )
        fig_cal.add_trace(
            go.Heatmap(
                z=z_dev,
                x=wk_labels,
                y=WEEKDAY_SHORT,
                colorscale="RdBu",
                zmid=0.0,
                zmin=-35.0,
                zmax=35.0,
                hoverongaps=False,
                hovertext=hov_grid,
                hovertemplate="%{hovertext}<extra></extra>",
                colorbar={"title": {"text": "% Dev", "side": "top"}, "thickness": 14, "len": 0.90},
                xgap=3,
                ygap=3,
            )
        )
        step = max(1, n_weeks // 12)
        fig_cal.update_layout(
            height=300,
            margin={"l": 10, "r": 10, "t": 20, "b": 26},
            xaxis={"tickvals": wk_labels[::step], "tickangle": 0},
            yaxis={"autorange": "reversed"},
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
        )

    st.plotly_chart(fig_cal, width="stretch")

with tab_seas:
    st.markdown(
        '<div class="section-caption">Mean daily pickups per complete released month (includes DST transition days) · Missing months left gapped</div>',
        unsafe_allow_html=True,
    )
    seas_df = daily_full_df.groupby(["year_num", "month_num"], as_index=False)["recorded_trips"].mean()
    fig_seas = go.Figure()
    for i, y in enumerate(avail_years):
        ysub = seas_df[seas_df["year_num"] == y].set_index("month_num")["recorded_trips"].reindex(range(1, 13))
        fig_seas.add_trace(
            go.Scatter(
                x=list(range(1, 13)),
                y=ysub.to_numpy(dtype=float),
                mode="lines+markers",
                name=str(y),
                connectgaps=False,
                line={"color": YEAR_PALETTE[i % len(YEAR_PALETTE)], "width": 2.6},
                marker={"size": 6},
                customdata=[MONTH_NAMES[m] for m in range(1, 13)],
                hovertemplate=f"<b>%{{customdata}} {y}</b><br>Mean Daily Pickups: %{{y:,.0f}}<extra></extra>",
            )
        )

    if time_view == "Monthly":
        fig_seas.add_vrect(
            x0=win_start.month - 0.35,
            x1=win_start.month + 0.35,
            fillcolor="rgba(59, 130, 246, 0.12)",
            line_width=0,
            annotation_text=MONTH_NAMES[win_start.month],
            annotation_position="top",
        )
    elif time_view == "Quarterly":
        fig_seas.add_vrect(
            x0=win_start.month - 0.40,
            x1=win_end.month + 0.40,
            fillcolor="rgba(59, 130, 246, 0.10)",
            line_width=0,
            annotation_text=period_label,
            annotation_position="top",
        )

    fig_seas.update_layout(
        height=380,
        margin={"l": 10, "r": 10, "t": 24, "b": 20},
        xaxis={"tickvals": list(range(1, 13)), "ticktext": [MONTH_NAMES[m] for m in range(1, 13)], "title": None},
        yaxis={"title": "Mean Daily Pickups", "gridcolor": "rgba(148,163,184,0.22)"},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_seas, width="stretch")

with tab_chk:
    active_slots = int(np.sum(~np.isnan(z_mat)))
    max_share_err = max((abs(s - 100.0) for s in share_verify), default=0.0)

    dst_in_daily = int(daily_full_df["pickup_date"].isin(win_dst_dates).sum())
    dst_in_hourly = int(obs_all["pickup_date"].isin(win_dst_dates).sum())
    dst_scored = int(
        anomaly_full[
            anomaly_full["pickup_date"].isin(win_dst_dates) & (anomaly_full["status"] == "Scored")
        ].shape[0]
    )

    chk_daily = win_cal[win_cal["pickup_date"].isin(daily_norm["pickup_date"])].set_index("pickup_date")["recorded_trips"].astype(np.int64)
    chk_norm = daily_norm.set_index("pickup_date")["recorded_trips"].astype(np.int64)
    max_sum_diff = int((chk_daily - chk_norm).abs().max()) if not chk_norm.empty else 0

    checks = [
        (
            "Weekly heatmap covers all 168 (7 × 24) slots",
            active_slots == 168 or len(daily_norm) < 7,
            f"populated={active_slots}/168",
        ),
        (
            "Each active service's 24 hourly shares sum to 100.00%",
            max_share_err < 1e-6,
            f"services={len(share_verify)}, max_drift={max_share_err:.2e}",
        ),
        (
            "DST dates retained in daily/seasonal & omitted from 24h profiles/anomalies",
            (dst_in_daily == len(win_dst_dates)) and (dst_in_hourly == 0) and (dst_scored == 0),
            f"omitted={len(win_dst_dates)}, in_daily={dst_in_daily}, in_hourly={dst_in_hourly}, scored={dst_scored}",
        ),
        (
            "Sum of 24 hourly counts == daily total across all normal dates",
            max_sum_diff == 0,
            f"max_abs_diff={max_sum_diff}",
        ),
    ]
    st.dataframe(
        pd.DataFrame([{"Check": c, "Status": "PASS" if ok else "FAIL", "Detail": d} for c, ok, d in checks]),
        hide_index=True,
        width="stretch",
    )
    if win_dst_dates:
        st.caption(f"DST transition dates inside active window: `{', '.join(str(d) for d in win_dst_dates)}`")

    st.markdown("**Monthly Audit Log (`gold.temporal_coverage`)**")
    st.dataframe(cov_df, hide_index=True, width="stretch", height=250)
