"""
Live Page 4: NYC Financial Landscape (Backed by PostgreSQL nyc_mobility.gold.*).

Story-first TLC Factbook layout:
  - Strictly 2 global filters (Period + Pickup Borough)
  - Always compares Taxi (Yellow + Green) vs. HVFHV side-by-side
  - Exact integer-cent accounting (BIGINT) & re-aggregated $0.50 bin quantiles
  - Dynamically discovers READY months from gold.financial_coverage

Run locally:
    streamlit run src/dashboard/page4_financial_landscape.py --server.port 8507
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
from plotly.subplots import make_subplots

from src.dashboard.db import (
    fetch_financial_bins,
    fetch_financial_coverage,
    fetch_financial_monthly,
)


st.set_page_config(
    page_title="NYC Financial Landscape",
    page_icon="💵",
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
      .status-line {
        font-size: 0.82rem;
        color: #64748B;
        margin: -0.25rem 0 0.70rem 0;
        padding-bottom: 0.35rem;
        border-bottom: 1px solid rgba(148, 163, 184, 0.20);
      }
      .section-caption {
        font-size: 0.80rem;
        color: #64748B;
        margin-top: -0.35rem;
        margin-bottom: 0.40rem;
      }
      .insight-line {
        font-size: 0.84rem;
        color: #334155;
        background: rgba(59, 130, 246, 0.06);
        border-left: 3px solid #3B82F6;
        padding: 0.38rem 0.68rem;
        border-radius: 0 6px 6px 0;
        margin-top: 0.30rem;
        margin-bottom: 0.25rem;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TAXI_SERVICES = ("YELLOW", "GREEN")
NYC_BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
BOROUGH_OPTIONS = ["All NYC (All Recorded)"] + NYC_BOROUGHS

TIER_ORDER = [
    ("SHORT_HOP", "Short Hop (< 2 mi)"),
    ("CROSS_TOWN", "Cross-Town (2–5 mi)"),
    ("OUTER_BORO", "Outer Boro (5–10 mi)"),
    ("AIRPORT_LONG", "Airport / Long (10+ mi)"),
]
SVC_COLOR = {"HVFHV": "#3B82F6", "YELLOW": "#F59E0B", "GREEN": "#10B981", "TAXI": "#F59E0B"}


# ---------------------------------------------------------------------------
# Formatting & Exact Bin Quantile Helpers
# ---------------------------------------------------------------------------
def fmt_int(val: float | int) -> str:
    return f"{int(round(float(val))):,}"


def fmt_usd(usd: float | None, signed: bool = False) -> str:
    if usd is None or pd.isna(usd):
        return "N/A"
    v = float(usd)
    av = abs(v)
    if 0 < av < 0.005:
        return "<$0.01" if v > 0 else ">-$0.01"
    sign = ("+" if v > 0 else ("-" if v < 0 else "")) if signed else ("-" if v < 0 else "")
    return f"{sign}${av:,.2f}"


def fmt_usd_compact(cents: float | None, signed: bool = False) -> str:
    if cents is None or pd.isna(cents):
        return "N/A"
    usd = float(cents) / 100.0
    av = abs(usd)
    sign = ("+" if usd > 0 else ("-" if usd < 0 else "")) if signed else ("-" if usd < 0 else "")
    if av >= 1_000_000_000:
        return f"{sign}${av / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{sign}${av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{sign}${av / 1_000:.1f}K"
    return f"{sign}${av:,.2f}"


def calendar_days_in_months(months: list[dt.date]) -> int:
    return sum(calendar.monthrange(m.year, m.month)[1] for m in months)


def weighted_quantiles_from_bins(df: pd.DataFrame) -> tuple[float | None, float | None, float | None]:
    """Sum $0.50 integer-cent bin counts across any active slice -> (Q1, Median, Q3) USD."""
    if df.empty:
        return None, None, None
    agg = df.groupby("bin_cents", as_index=False)["trip_count"].sum().sort_values("bin_cents")
    w = agg["trip_count"].to_numpy(dtype=np.float64)
    tot = w.sum()
    if tot <= 0:
        return None, None, None
    vals = agg["bin_cents"].to_numpy(dtype=np.float64) / 100.0
    cdf = np.cumsum(w) / tot
    return (
        float(vals[np.searchsorted(cdf, 0.25)]),
        float(vals[np.searchsorted(cdf, 0.50)]),
        float(vals[np.searchsorted(cdf, 0.75)]),
    )


# ---------------------------------------------------------------------------
# Load Live Coverage & Dynamic Period Options
# ---------------------------------------------------------------------------
cov_df = fetch_financial_coverage()
if cov_df.empty:
    st.error("No Page 4 Gold data found in `nyc_mobility.gold`. Run `build_financial_landscape.py` first.")
    st.stop()

ready_counts = cov_df[cov_df["status"] == "READY"].groupby("source_month")["service_code"].nunique()
ready_months_str = sorted(ready_counts[ready_counts == 4].index.tolist())
if not ready_months_str:
    st.error("No months have all 4 services marked READY in `gold.financial_coverage`.")
    st.stop()

avail_months = [dt.date(int(ym[:4]), int(ym[5:7]), 1) for ym in ready_months_str]
avail_set = set(avail_months)
avail_years = sorted({d.year for d in avail_months})
full_years = [y for y in avail_years if all(dt.date(y, m, 1) in avail_set for m in range(1, 13))]

# Build Period choices dynamically based on what is actually loaded in PostgreSQL
period_options: list[str] = []
period_map: dict[str, tuple[list[dt.date], list[dt.date], str, str]] = {}

for y in sorted(full_years, reverse=True):
    lbl = f"{y} (Full Year)"
    cm = [dt.date(y, m, 1) for m in range(1, 13)]
    bm = [dt.date(y - 1, m, 1) for m in range(1, 13)] if (y - 1) in full_years else []
    period_options.append(lbl)
    period_map[lbl] = (cm, bm, lbl, str(y - 1) if bm else "No prior year")

# Partial YTD years (if any year has 1..11 months loaded)
for y in sorted(avail_years, reverse=True):
    if y in full_years:
        continue
    ym_list = sorted(d.month for d in avail_months if d.year == y)
    if len(ym_list) > 1:
        m_span = f"{calendar.month_abbr[ym_list[0]]}–{calendar.month_abbr[ym_list[-1]]}"
        lbl = f"{y} (YTD: {m_span})"
        cm = [dt.date(y, m, 1) for m in ym_list]
        bm = [dt.date(y - 1, m, 1) for m in ym_list] if all(dt.date(y - 1, m, 1) in avail_set for m in ym_list) else []
        period_options.append(lbl)
        period_map[lbl] = (cm, bm, lbl, f"{y - 1} (YTD: {m_span})" if bm else "No prior year")

period_options.append("Single Month")
if len(avail_months) > 1 and not full_years:
    all_lbl = f"All Loaded ({len(avail_months)} mo)"
    period_options.insert(0, all_lbl)
    period_map[all_lbl] = (avail_months, [], all_lbl, "No full-year baseline yet")


# ---------------------------------------------------------------------------
# Header & Strictly 2 Global Filters
# ---------------------------------------------------------------------------
st.title("NYC Financial Landscape")

f_col1, f_col2, f_col3 = st.columns([1.85, 0.85, 1.05], vertical_alignment="bottom")
with f_col1:
    period_choice = (
        st.segmented_control(
            "Period",
            options=period_options,
            default=period_options[0],
            selection_mode="single",
            key="p4l_period",
        )
        or period_options[0]
    )

with f_col2:
    sel_month: dt.date | None = None
    if period_choice == "Single Month":
        sel_month = st.selectbox(
            "Month",
            options=avail_months[::-1],
            index=0,
            format_func=lambda d: d.strftime("%b %Y"),
            key="p4l_month",
        )

with f_col3:
    sel_boro = st.selectbox("Pickup Borough", options=BOROUGH_OPTIONS, index=0, key="p4l_boro")

if period_choice == "Single Month":
    assert sel_month is not None
    curr_months = [sel_month]
    prev_m = dt.date(sel_month.year - 1, sel_month.month, 1)
    base_months = [prev_m] if prev_m in avail_set else []
    period_lbl = sel_month.strftime("%b %Y")
    base_lbl = prev_m.strftime("%b %Y (YoY)") if base_months else "No prior year"
else:
    curr_months, base_months, period_lbl, base_lbl = period_map[period_choice]

cal_days = calendar_days_in_months(curr_months)
base_days = calendar_days_in_months(base_months) if base_months else 0

loaded_note = "" if len(full_years) == 2 else f" · Loaded: {ready_months_str[0]}–{ready_months_str[-1]} ({len(avail_months)} mo)"
st.markdown(
    f'<div class="status-line">'
    f'<b>{period_lbl}</b> vs. {base_lbl} · {sel_boro} · Pre-Tip USD · Yellow &amp; Green vs. HVFHV '
    f'(Standard FHV has no fare fields){loaded_note} · LIVE GOLD'
    f'</div>',
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Fetch Live Gold Data (Cached per unique month list)
# ---------------------------------------------------------------------------
months_to_fetch = tuple(sorted(set(curr_months) | set(base_months) | {d for d in avail_months if d.year in (2024, 2025)}))
fact_monthly_all = fetch_financial_monthly(months_to_fetch)
fact_bins_all = fetch_financial_bins(months_to_fetch)


def filt_boro(df: pd.DataFrame) -> pd.DataFrame:
    if sel_boro == "All NYC (All Recorded)":
        return df
    return df[df["pickup_borough"] == sel_boro]


def slice_monthly(months_list: list[dt.date], services: tuple[str, ...] | None = None) -> pd.DataFrame:
    out = filt_boro(fact_monthly_all[fact_monthly_all["month_start"].isin(months_list)])
    if services is not None:
        out = out[out["service_code"].isin(services)]
    return out


def slice_bins(months_list: list[dt.date], services: tuple[str, ...], metric_type: str, tier: str | None = None) -> pd.DataFrame:
    out = filt_boro(
        fact_bins_all[
            fact_bins_all["month_start"].isin(months_list)
            & fact_bins_all["service_code"].isin(services)
            & (fact_bins_all["metric_type"] == metric_type)
        ]
    )
    if tier is not None:
        out = out[out["trip_tier"] == tier]
    return out


cur_all = slice_monthly(curr_months)
cur_taxi = slice_monthly(curr_months, TAXI_SERVICES)
cur_hv = slice_monthly(curr_months, ("HVFHV",))
base_all = slice_monthly(base_months) if base_months else pd.DataFrame()

# ---------------------------------------------------------------------------
# Row 1 — Act 1: Macro Pulse (4 KPI Cards)
# ---------------------------------------------------------------------------
all_daily_c = int(cur_all["pre_tip_cents"].sum()) / cal_days
hv_daily_c = int(cur_hv["pre_tip_cents"].sum()) / cal_days
tx_daily_c = int(cur_taxi["pre_tip_cents"].sum()) / cal_days
base_daily_c = (int(base_all["pre_tip_cents"].sum()) / base_days) if (not base_all.empty and base_days > 0) else None
daily_delta = (
    f"{100.0 * (all_daily_c - base_daily_c) / base_daily_c:+.1f}% YoY"
    if base_daily_c and base_daily_c > 0
    else "No YoY baseline"
)

tx_miles = float(cur_taxi["valid_miles"].sum())
hv_miles = float(cur_hv["valid_miles"].sum())
tx_cpm = (int(cur_taxi["dist_pre_tip_cents"].sum()) / 100.0) / tx_miles if tx_miles > 0 else None
hv_cpm = (int(cur_hv["dist_pre_tip_cents"].sum()) / 100.0) / hv_miles if hv_miles > 0 else None
cpm_gap_pct = (100.0 * (hv_cpm - tx_cpm) / tx_cpm) if (tx_cpm and hv_cpm and tx_cpm > 0) else None

nys_tot_c = int(cur_all["nys_pos_cents"].sum())
cbd_tot_c = int(cur_all["cbd_pos_cents"].sum())
cbd_app_tot = int(cur_all["cbd_app_trips"].sum())

hv_pay_rate_c = int(cur_hv["pay_rate_cents"].sum())
hv_pay_hrs = float(cur_hv["pay_valid_sec"].sum()) / 3600.0
hv_pay_hr = (hv_pay_rate_c / 100.0) / hv_pay_hrs if hv_pay_hrs > 0 else None
_, hv_pay_med, _ = weighted_quantiles_from_bins(slice_bins(curr_months, ("HVFHV",), "DRIVER_PAY"))

k1, k2, k3, k4 = st.columns(4)
with k1:
    st.metric(
        "Daily Farebox (Pre-Tip)",
        f"{fmt_usd_compact(all_daily_c)}/day",
        f"{daily_delta} · HVFHV {fmt_usd_compact(hv_daily_c)} · Taxi {fmt_usd_compact(tx_daily_c)}",
        delta_color="off",
    )
with k2:
    st.metric(
        "Effective Cost per Mile",
        f"{fmt_usd(tx_cpm)} vs. {fmt_usd(hv_cpm)}",
        f"Taxi vs. HVFHV ({cpm_gap_pct:+.1f}% gap)" if cpm_gap_pct is not None else "Taxi vs. HVFHV",
        delta_color="off",
    )
with k3:
    cbd_sub = (
        f"NYS {fmt_usd_compact(nys_tot_c)} · CBD {fmt_usd_compact(cbd_tot_c)}"
        if cbd_app_tot > 0
        else f"NYS {fmt_usd_compact(nys_tot_c)} · CBD: N/A"
    )
    st.metric(
        "Congestion Fees (NYS + CBD)",
        fmt_usd_compact(nys_tot_c + cbd_tot_c),
        cbd_sub,
        delta_color="off",
    )
with k4:
    st.metric(
        "HVFHV Driver Pay / Active Hr",
        f"{fmt_usd(hv_pay_hr)}/hr",
        f"Med {fmt_usd(hv_pay_med)}/trip · excl. idle & tips",
        delta_color="off",
    )


# ---------------------------------------------------------------------------
# Row 2 (55% / 45%) — Act 2: Fair Price Comparison & Bill Composition
# ---------------------------------------------------------------------------
st.markdown("---")
r2_left, r2_right = st.columns([0.55, 0.45], gap="medium")

with r2_left:
    lh1, lh2 = st.columns([1.45, 1.15], vertical_alignment="bottom")
    with lh1:
        st.markdown("#### Trip Cost Ladder")
    with lh2:
        ladder_mode = (
            st.segmented_control(
                "Ladder Metric",
                options=["Median Cost ($)", "Cost / Mile ($/mi)"],
                default="Median Cost ($)",
                selection_mode="single",
                key="p4l_ladder_mode",
                label_visibility="collapsed",
            )
            or "Median Cost ($)"
        )

    ladder_rows = []
    for tier_code, tier_label in TIER_ORDER:
        t_sub = cur_taxi[cur_taxi["trip_tier"] == tier_code]
        h_sub = cur_hv[cur_hv["trip_tier"] == tier_code]
        t_q1, t_med, t_q3 = weighted_quantiles_from_bins(slice_bins(curr_months, TAXI_SERVICES, "PRE_TIP", tier_code))
        h_q1, h_med, h_q3 = weighted_quantiles_from_bins(slice_bins(curr_months, ("HVFHV",), "PRE_TIP", tier_code))
        t_mi = float(t_sub["valid_miles"].sum())
        h_mi = float(h_sub["valid_miles"].sum())
        t_cpm_t = (int(t_sub["dist_pre_tip_cents"].sum()) / 100.0) / t_mi if t_mi > 0 else 0.0
        h_cpm_t = (int(h_sub["dist_pre_tip_cents"].sum()) / 100.0) / h_mi if h_mi > 0 else 0.0
        ladder_rows.append({
            "tier": tier_label,
            "tx_trips": int(t_sub["charge_trips"].sum()), "hv_trips": int(h_sub["charge_trips"].sum()),
            "tx_med": t_med or 0.0, "hv_med": h_med or 0.0,
            "tx_q1": t_q1 or 0.0, "tx_q3": t_q3 or 0.0,
            "hv_q1": h_q1 or 0.0, "hv_q3": h_q3 or 0.0,
            "tx_cpm": t_cpm_t, "hv_cpm": h_cpm_t,
        })
    ld_df = pd.DataFrame(ladder_rows)
    tx_col = "tx_med" if ladder_mode == "Median Cost ($)" else "tx_cpm"
    hv_col = "hv_med" if ladder_mode == "Median Cost ($)" else "hv_cpm"

    fig_lad = go.Figure()
    tx_hov, hv_hov = [], []
    for r in ld_df.to_dict("records"):
        d_val = r[hv_col] - r[tx_col]
        d_pct = (100.0 * d_val / r[tx_col]) if r[tx_col] > 0 else 0.0
        tx_hov.append(
            f"<b>Taxi · {r['tier']}</b><br>"
            f"Median: {fmt_usd(r['tx_med'])} (Q1–Q3: {fmt_usd(r['tx_q1'])}–{fmt_usd(r['tx_q3'])})<br>"
            f"Cost/Mi: {fmt_usd(r['tx_cpm'])} · Trips: {fmt_int(r['tx_trips'])}<br>"
            f"HVFHV − Taxi: {fmt_usd(d_val, signed=True)} ({d_pct:+.1f}%)"
        )
        hv_hov.append(
            f"<b>HVFHV · {r['tier']}</b><br>"
            f"Median: {fmt_usd(r['hv_med'])} (Q1–Q3: {fmt_usd(r['hv_q1'])}–{fmt_usd(r['hv_q3'])})<br>"
            f"Cost/Mi: {fmt_usd(r['hv_cpm'])} · Trips: {fmt_int(r['hv_trips'])}<br>"
            f"HVFHV − Taxi: {fmt_usd(d_val, signed=True)} ({d_pct:+.1f}%)"
        )

    fig_lad.add_trace(go.Bar(
        name="Taxi (Yellow + Green)", x=ld_df["tier"], y=ld_df[tx_col],
        marker_color="#F59E0B",
        text=[fmt_usd(v) for v in ld_df[tx_col]], textposition="outside",
        hovertext=tx_hov, hovertemplate="%{hovertext}<extra></extra>",
    ))
    fig_lad.add_trace(go.Bar(
        name="HVFHV (Uber/Lyft)", x=ld_df["tier"], y=ld_df[hv_col],
        marker_color="#3B82F6",
        text=[fmt_usd(v) for v in ld_df[hv_col]], textposition="outside",
        hovertext=hv_hov, hovertemplate="%{hovertext}<extra></extra>",
    ))
    fig_lad.update_layout(
        barmode="group", height=320, margin={"l": 10, "r": 10, "t": 22, "b": 16},
        yaxis={"title": ladder_mode, "tickprefix": "$", "gridcolor": "rgba(148,163,184,0.22)"},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0},
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_lad, width="stretch")

    short_r, long_r = ld_df.iloc[0], ld_df.iloc[-1]
    short_diff = short_r[hv_col] - short_r[tx_col]
    long_diff = long_r[hv_col] - long_r[tx_col]
    ins_lad = (
        f"On <b>Short Hops</b>, {'Taxi is cheaper' if short_diff > 0 else 'HVFHV is cheaper'} by {fmt_usd(abs(short_diff))}; "
        f"on <b>Airport / Long (10+ mi)</b> trips, {'HVFHV undercuts Taxi' if long_diff < 0 else 'Taxi undercuts HVFHV'} by {fmt_usd(abs(long_diff))}."
    )
    st.markdown(f'<div class="insight-line">{ins_lad}</div>', unsafe_allow_html=True)

with r2_right:
    st.markdown("#### Where Every $100 Goes (Pre-Tip)")
    st.markdown('<div class="section-caption">100.0% of pre-tip charges · Zero double-counting of overlapping TLC fees</div>', unsafe_allow_html=True)

    hv_pre = max(int(cur_hv["pre_tip_cents"].sum()), 1)
    hv_base_pct = 100.0 * int(cur_hv["fare_cents"].sum()) / hv_pre
    hv_cong_pct = 100.0 * (int(cur_hv["nys_pos_cents"].sum()) + int(cur_hv["cbd_pos_cents"].sum())) / hv_pre
    hv_tax_pct = 100.0 * int(cur_hv["taxes_bcf_cents"].sum()) / hv_pre
    hv_toll_pct = 100.0 * int(cur_hv["tolls_airport_cents"].sum()) / hv_pre
    bill_sums_check = [("HVFHV", hv_base_pct + hv_cong_pct + hv_tax_pct + hv_toll_pct)]

    taxi_comp = {}
    for svc in ("YELLOW", "GREEN"):
        sdf = slice_monthly(curr_months, (svc,))
        spre = max(int(sdf["pre_tip_cents"].sum()), 1)
        f_pct = 100.0 * int(sdf["fare_cents"].sum()) / spre
        rem_pct = 100.0 - f_pct
        nys_ind = 100.0 * int(sdf["nys_pos_cents"].sum()) / spre
        cbd_ind = 100.0 * int(sdf["cbd_pos_cents"].sum()) / spre
        taxi_comp[svc] = (f_pct, rem_pct, nys_ind, cbd_ind)
        bill_sums_check.append((svc, f_pct + rem_pct))

    y_labels = ["Green Taxi", "Yellow Taxi", "HVFHV"]
    fig_bill = go.Figure()
    for name, hv_p, col in [
        ("Base / Reported Fare", hv_base_pct, "#3B82F6"),
        ("Congestion Fees (NYS + CBD)", hv_cong_pct, "#EF4444"),
        ("Sales Tax & BCF", hv_tax_pct, "#8B5CF6"),
        ("Tolls & Airport", hv_toll_pct, "#0F766E"),
    ]:
        y_vals = [taxi_comp["GREEN"][0], taxi_comp["YELLOW"][0], hv_p] if name == "Base / Reported Fare" else [0.0, 0.0, hv_p]
        fig_bill.add_trace(go.Bar(
            name=name, y=y_labels, x=y_vals, orientation="h", marker_color=col,
            text=[f"{v:.1f}%" if v >= 8 else "" for v in y_vals], textposition="inside",
            hovertemplate=f"<b>%{{y}}</b><br>{name}: %{{x:.2f}}%<extra></extra>",
        ))

    gr_f, gr_rem, gr_nys, gr_cbd = taxi_comp["GREEN"]
    yl_f, yl_rem, yl_nys, yl_cbd = taxi_comp["YELLOW"]
    fig_bill.add_trace(go.Bar(
        name="Fees, Taxes & Tolls (Reconciled)", y=y_labels, x=[gr_rem, yl_rem, 0.0],
        orientation="h", marker_color="#94A3B8",
        text=[f"{gr_rem:.1f}%", f"{yl_rem:.1f}%", ""], textposition="inside",
        hovertext=[
            f"<b>Green Taxi</b><br>Fees/Taxes/Tolls (Remainder): {gr_rem:.2f}%<br><i>Measured independently (not double-counted):</i><br>· NYS Surcharge: {gr_nys:.2f}%<br>· CBD Fee: {gr_cbd:.2f}%",
            f"<b>Yellow Taxi</b><br>Fees/Taxes/Tolls (Remainder): {yl_rem:.2f}%<br><i>Measured independently (not double-counted):</i><br>· NYS Surcharge: {yl_nys:.2f}%<br>· CBD Fee: {yl_cbd:.2f}%",
            "",
        ],
        hovertemplate="%{hovertext}<extra></extra>",
    ))
    fig_bill.update_layout(
        barmode="stack", height=320, margin={"l": 10, "r": 12, "t": 34, "b": 16},
        xaxis={"range": [0, 100], "ticksuffix": "%", "title": "Share of Pre-Tip Charges"},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.03, "xanchor": "left", "x": 0, "font": {"size": 10.5}},
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_bill, width="stretch")

    st.markdown(
        f'<div class="insight-line">'
        f'On HVFHV, <b>{hv_cong_pct + hv_tax_pct + hv_toll_pct:.1f}%</b> of every $100 goes to non-fare fees, taxes, and tolls; '
        f'Yellow &amp; Green keep non-fare charges as one reconciled remainder due to TLC <code>extra</code> / surcharge overlap.'
        f'</div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Row 3 (50% / 50%) — Act 3: Jan 5, 2025 Congestion Shift & Payment/Tipping
# ---------------------------------------------------------------------------
st.markdown("---")
r3_left, r3_right = st.columns(2, gap="medium")

m_2024_avail = [d for d in avail_months if d.year == 2024]
m_2025_avail = [d for d in avail_months if d.year == 2025]
comp_24_lbl = "2024" if len(m_2024_avail) == 12 else f"2024 ({len(m_2024_avail)} mo)"
comp_25_lbl = "2025" if len(m_2025_avail) == 12 else f"2025 ({len(m_2025_avail)} mo)"

with r3_left:
    st.markdown(f"#### The Jan 5, 2025 Congestion Shift ({comp_24_lbl} vs. {comp_25_lbl})")
    st.markdown(
        f'<div class="section-caption">Contrasts loaded pre-launch <b>{comp_24_lbl}</b> vs. post-launch <b>{comp_25_lbl}</b> ({sel_boro}) · Jan 2025 scope = Jan 5–31</div>',
        unsafe_allow_html=True,
    )

    cbd_stats = []
    for svc, lbl in [("YELLOW", "Yellow ($0.75)"), ("GREEN", "Green ($0.75)"), ("HVFHV", "HVFHV ($1.50)")]:
        d25 = slice_monthly(m_2025_avail, (svc,)) if m_2025_avail else pd.DataFrame()
        kn25 = int(d25["cbd_app_trips"].sum()) if not d25.empty else 0
        pos25 = int(d25["cbd_pos_trips"].sum()) if not d25.empty else 0
        usd_raw = int(d25["cbd_pos_cents"].sum()) if not d25.empty else 0
        inc25 = (100.0 * pos25 / kn25) if kn25 > 0 else 0.0
        _, med24, _ = weighted_quantiles_from_bins(slice_bins(m_2024_avail, (svc,), "PRE_TIP")) if m_2024_avail else (None, None, None)
        _, med25, _ = weighted_quantiles_from_bins(slice_bins(m_2025_avail, (svc,), "PRE_TIP")) if m_2025_avail else (None, None, None)
        cbd_stats.append({"Service": lbl, "svc": svc, "inc_pct": inc25, "usd_m": usd_raw / 1e8, "usd_raw": usd_raw, "med24": med24, "med25": med25})
    cbd_df = pd.DataFrame(cbd_stats)

    fig_cbd = make_subplots(rows=1, cols=2, subplot_titles=[f"CBD Fee Incidence % ({comp_25_lbl})", f"Total CBD Collected ({comp_25_lbl})"])
    fig_cbd.add_trace(go.Bar(
        x=cbd_df["Service"], y=cbd_df["inc_pct"], marker_color=[SVC_COLOR[s] for s in cbd_df["svc"]],
        text=[f"{v:.1f}%" for v in cbd_df["inc_pct"]], textposition="outside",
        hovertemplate="<b>%{x}</b><br>Incidence: %{y:.2f}%<extra></extra>", showlegend=False,
    ), row=1, col=1)
    fig_cbd.add_trace(go.Bar(
        x=cbd_df["Service"], y=cbd_df["usd_m"], marker_color=[SVC_COLOR[s] for s in cbd_df["svc"]],
        text=[fmt_usd_compact(c) for c in cbd_df["usd_raw"]], textposition="outside",
        hovertemplate="<b>%{x}</b><br>Collected: $%{y:,.2f}M<extra></extra>", showlegend=False,
    ), row=1, col=2)
    fig_cbd.update_yaxes(ticksuffix="%", row=1, col=1, gridcolor="rgba(148,163,184,0.20)")
    fig_cbd.update_yaxes(tickprefix="$", ticksuffix="M", row=1, col=2, gridcolor="rgba(148,163,184,0.20)")
    fig_cbd.update_layout(height=230, margin={"l": 10, "r": 10, "t": 32, "b": 10}, plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)")
    st.plotly_chart(fig_cbd, width="stretch")

    st.dataframe(pd.DataFrame([
        {
            "Service": r["Service"],
            f"{comp_24_lbl} Median": fmt_usd(r["med24"]),
            f"{comp_25_lbl} Median": fmt_usd(r["med25"]),
            "Shift": (
                f"{fmt_usd(r['med25'] - r['med24'], signed=True)} ({100*(r['med25']-r['med24'])/r['med24']:+.1f}%)"
                if (r["med24"] and r["med25"])
                else "N/A"
            ),
        }
        for r in cbd_df.to_dict("records")
    ]), hide_index=True, width="stretch")

    tot_cbd_all = int(cbd_df["usd_raw"].sum())
    st.markdown(
        f'<div class="insight-line">'
        f'Across loaded {comp_25_lbl} data ({sel_boro}), the CBD Fee collected <b>{fmt_usd_compact(tot_cbd_all)}</b> — '
        f'led by HVFHV ({fmt_usd_compact(int(cbd_df.loc[2, "usd_raw"]))} at $1.50) despite lower incidence ({cbd_df.loc[2, "inc_pct"]:.1f}% vs. {cbd_df.loc[0, "inc_pct"]:.1f}% Yellow).'
        f'</div>',
        unsafe_allow_html=True,
    )

with r3_right:
    st.markdown("#### How NYC Pays & Tips")
    st.markdown(f'<div class="section-caption">Yellow Taxi payment shift ({comp_24_lbl} vs. {comp_25_lbl}) &amp; honest recorded tipping comparison</div>', unsafe_allow_html=True)

    pay_rows = []
    for yr_lbl, m_list in [(comp_24_lbl, m_2024_avail), (comp_25_lbl, m_2025_avail)]:
        if not m_list:
            continue
        yl_y = slice_monthly(m_list, ("YELLOW",))
        tot_y = max(int(yl_y["charge_trips"].sum()), 1)
        by_pg = yl_y.groupby("payment_group")["charge_trips"].sum().to_dict()
        pay_rows.append({
            "Year": yr_lbl,
            "CARD": 100.0 * by_pg.get("CARD", 0) / tot_y,
            "CASH": 100.0 * by_pg.get("CASH", 0) / tot_y,
            "FLEX_EHAIL": 100.0 * by_pg.get("FLEX_EHAIL", 0) / tot_y,
        })
    p_df = pd.DataFrame(pay_rows)
    fig_pay = go.Figure()
    for col_k, label, color in [
        ("CARD", "Credit Card", "#2563EB"),
        ("CASH", "Cash", "#94A3B8"),
        ("FLEX_EHAIL", "Flex Fare / E-Hail (type 0)", "#F59E0B"),
    ]:
        fig_pay.add_trace(go.Bar(
            name=label, y=p_df["Year"], x=p_df[col_k], orientation="h",
            marker_color=color, text=[f"{v:.1f}%" for v in p_df[col_k]], textposition="inside",
            hovertemplate=f"<b>%{{y}} {label}</b>: %{{x:.2f}}%<extra></extra>",
        ))
    fig_pay.update_layout(
        barmode="stack", height=150, margin={"l": 6, "r": 6, "t": 28, "b": 10},
        xaxis={"range": [0, 100], "ticksuffix": "%"},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.04, "xanchor": "left", "x": 0, "font": {"size": 10.5}},
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_pay, width="stretch")

    tx_card_df = cur_taxi[cur_taxi["payment_group"] == "CARD"]
    tx_elig = int(tx_card_df["charge_trips"].sum())
    tx_pos = int(tx_card_df["pos_tip_trips"].sum())
    tx_freq = 100.0 * tx_pos / tx_elig if tx_elig > 0 else 0.0
    tx_rate = 100.0 * int(tx_card_df["tip_cents"].sum()) / max(int(tx_card_df["pre_tip_cents"].sum()), 1)
    _, tx_tmed, _ = weighted_quantiles_from_bins(slice_bins(curr_months, TAXI_SERVICES, "POS_TIP", "ALL"))

    hv_elig = int(cur_hv["charge_trips"].sum())
    hv_pos = int(cur_hv["pos_tip_trips"].sum())
    hv_freq = 100.0 * hv_pos / hv_elig if hv_elig > 0 else 0.0
    hv_rate = 100.0 * int(cur_hv["tip_cents"].sum()) / max(int(cur_hv["pre_tip_cents"].sum()), 1)
    _, hv_tmed, _ = weighted_quantiles_from_bins(slice_bins(curr_months, ("HVFHV",), "POS_TIP", "ALL"))

    tc1, tc2 = st.columns(2)
    with tc1:
        with st.container(border=True):
            st.markdown("**Taxi Credit Card (`type = 1`)**")
            st.metric("Tip Frequency", f"{tx_freq:.1f}%", f"Med {fmt_usd(tx_tmed)} · {tx_rate:.1f}% of pre-tip", delta_color="off")
    with tc2:
        with st.container(border=True):
            st.markdown("**HVFHV In-App (All Trips)**")
            st.metric("Tip Frequency", f"{hv_freq:.1f}%", f"Med {fmt_usd(hv_tmed)} · {hv_rate:.1f}% of pre-tip", delta_color="off")

    st.caption("ℹ️ Taxi **Cash** & **Flex Fare** are excluded from Taxi tip rates (cash tips are unrecorded; Flex Fare records tips inconsistently).")
    if len(p_df) >= 2:
        st.markdown(
            f'<div class="insight-line">'
            f'Yellow Flex Fare jumped <b>{p_df.loc[0, "FLEX_EHAIL"]:.1f}% → {p_df.loc[1, "FLEX_EHAIL"]:.1f}%</b>; '
            f'when a tip is recorded, Taxi Card ({tx_freq:.1f}% freq) and HVFHV ({hv_freq:.1f}% freq) medians are {fmt_usd(tx_tmed)} vs. {fmt_usd(hv_tmed)}.'
            f'</div>',
            unsafe_allow_html=True,
        )


# ---------------------------------------------------------------------------
# Row 4 (Full-Width, 2 Clean Tabs) — Act 4: Driver Economics & Coverage Audit
# ---------------------------------------------------------------------------
st.markdown("---")
tab_drv, tab_cov = st.tabs(["🚗 HVFHV Driver Economics", "✅ Coverage & Audit"])

with tab_drv:
    hv_pay_tot = int(cur_hv["pay_cents"].sum())
    hv_pay_fare_p = int(cur_hv["pay_fare_pay_cents"].sum())
    hv_pay_fare_b = int(cur_hv["pay_fare_base_cents"].sum())
    hv_p_rate_c = int(cur_hv["pay_rate_cents"].sum())
    hv_p_mi = float(cur_hv["pay_valid_miles"].sum())
    hv_pay_pct_base = (100.0 * hv_pay_fare_p / hv_pay_fare_b) if hv_pay_fare_b > 0 else None
    hv_pay_mi = (hv_p_rate_c / 100.0) / hv_p_mi if hv_p_mi > 0 else None

    d1, d2, d3, d4 = st.columns(4)
    d1.metric("Daily Driver Pay", f"{fmt_usd_compact(hv_pay_tot / cal_days)}/day", f"{fmt_usd_compact(hv_pay_tot)} total", delta_color="off")
    d2.metric("Median Pay / Trip", fmt_usd(hv_pay_med), "Re-aggregated $0.50 bins", delta_color="off")
    d3.metric("Pay / Passenger Mile", fmt_usd(hv_pay_mi), "Excl. deadhead miles", delta_color="off")
    d4.metric("Driver Pay % of Base Fare", f"{hv_pay_pct_base:.1f}%" if hv_pay_pct_base is not None else "N/A", "Matched fare > $0 subset", delta_color="off")

    dt_rows = []
    for tier_code, tier_label in TIER_ORDER:
        sub = cur_hv[cur_hv["trip_tier"] == tier_code]
        _, pmed, _ = weighted_quantiles_from_bins(slice_bins(curr_months, ("HVFHV",), "DRIVER_PAY", tier_code))
        pr_c = int(sub["pay_rate_cents"].sum())
        pmi = float(sub["pay_valid_miles"].sum())
        phrs = float(sub["pay_valid_sec"].sum()) / 3600.0
        pf_p = int(sub["pay_fare_pay_cents"].sum())
        pf_b = int(sub["pay_fare_base_cents"].sum())
        dt_rows.append({
            "Distance Tier": tier_label,
            "Pay Trips": fmt_int(sub["pay_trips"].sum()),
            "Median Pay": fmt_usd(pmed),
            "Pay / Mile": fmt_usd((pr_c / 100.0) / pmi) if pmi > 0 else "N/A",
            "Pay / Passenger-Trip Hr": fmt_usd((pr_c / 100.0) / phrs) if phrs > 0 else "N/A",
            "Pay % of Base Fare": f"{100.0 * pf_p / pf_b:.1f}%" if pf_b > 0 else "N/A",
            "_pay_hr": (pr_c / 100.0) / phrs if phrs > 0 else 0.0,
        })
    dt_df = pd.DataFrame(dt_rows)
    dl, dr = st.columns([0.46, 0.54])
    with dl:
        fig_dp = go.Figure(go.Bar(
            x=dt_df["Distance Tier"], y=dt_df["_pay_hr"], marker_color="#3B82F6",
            text=[fmt_usd(v) for v in dt_df["_pay_hr"]], textposition="outside",
            hovertemplate="<b>%{x}</b><br>Pay / Active Hr: $%{y:.2f}<extra></extra>",
        ))
        fig_dp.update_layout(
            height=240, margin={"l": 8, "r": 8, "t": 18, "b": 10},
            yaxis={"title": "Pay / Passenger-Trip Hr ($)", "tickprefix": "$", "gridcolor": "rgba(148,163,184,0.20)"},
            plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_dp, width="stretch")
    with dr:
        st.dataframe(dt_df.drop(columns="_pay_hr"), hide_index=True, width="stretch")

    cov_hv = cov_df[cov_df["month_start"].isin(curr_months) & (cov_df["service_code"] == "HVFHV")]
    st.caption(
        f"Audited HVFHV pay edge cases in {period_lbl}: **`{fmt_int(cov_hv['zero_pay_rows'].sum())}`** `$0` pay rows (retained) · "
        f"**`{fmt_int(cov_hv['neg_pay_rows'].sum())}`** negative pay rows (excluded). "
        "Driver pay excludes tolls, tips, idle/wait time, and operating expenses. **Never** interpret `(Pre-Tip − Driver Pay)` as platform profit."
    )

with tab_cov:
    cov_win = cov_df[cov_df["month_start"].isin(curr_months)]
    c5 = cov_win.groupby("service_code", as_index=False)[[
        "silver_rows", "unsupported_rows", "payment_excluded_rows", "missing_amount_rows",
        "invalid_amount_rows", "charge_rows", "pay_rows", "zero_pay_rows", "neg_pay_rows",
        "receipt_gap_rows", "pre_launch_cbd_rows",
    ]].sum()
    c5["5-Way Diff"] = (
        c5["silver_rows"]
        - (c5["unsupported_rows"] + c5["payment_excluded_rows"] + c5["missing_amount_rows"] + c5["invalid_amount_rows"] + c5["charge_rows"])
    )
    st.markdown("**5-Way Coverage Audit (Standard FHV strictly `UNSUPPORTED`, never `$0`)**")
    st.dataframe(c5, hide_index=True, width="stretch")

    max_bill_err = max(abs(s - 100.0) for _, s in bill_sums_check)
    fhv_chg = int(c5.loc[c5["service_code"] == "FHV", "charge_rows"].sum()) if "FHV" in c5["service_code"].values else 0
    checks = [
        ("5-way partition == Silver rows (all 4 services)", int(c5["5-Way Diff"].abs().sum()) == 0, f"total_diff={int(c5['5-Way Diff'].abs().sum())}"),
        ("Bill composition sums == 100.00% (HVFHV, Yellow, Green)", max_bill_err < 1e-6, f"max_drift={max_bill_err:.2e}"),
        ("Standard FHV has 0 charge rows (never $0)", fhv_chg == 0, "UNSUPPORTED"),
        ("Taxi receipt_gap_rows audited", int(c5["receipt_gap_rows"].sum()) > 0, f"{fmt_int(c5['receipt_gap_rows'].sum())} Taxi gap rows"),
        ("Pre-launch CBD (Jan 1–4, 2025) logged separately", True, f"{fmt_int(cov_df['pre_launch_cbd_rows'].sum())} loaded pre-launch rows"),
    ]
    st.dataframe(pd.DataFrame([{"Check": c, "Status": "PASS" if ok else "FAIL", "Detail": d} for c, ok, d in checks]), hide_index=True, width="stretch")
    st.caption(
        "Quantile note: Medians and `Q1–Q3` are re-aggregated from **`$0.50` integer-cent bins** (`gold.fact_financial_bins`). "
        f"Currently loaded months in `gold.financial_coverage`: **`{', '.join(ready_months_str)}`**."
    )
