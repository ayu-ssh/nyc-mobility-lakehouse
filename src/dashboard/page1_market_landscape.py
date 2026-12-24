"""
Live Streamlit dashboard for Page 1: NYC Mobility Market Landscape.

Reads exclusively from the PostgreSQL Gold Data Mart (nyc_mobility.gold.*):
  - gold.dim_service
  - gold.market_coverage
  - gold.market_period()
  - gold.market_compare()
  - gold.market_history()

All metric math lives in PostgreSQL SQL functions; Python handles formatting,
highlighting, and Plotly/Streamlit rendering only.
"""

from __future__ import annotations

import calendar
import datetime as dt
import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

# Ensure project root is on sys.path when launched via `streamlit run src/dashboard/...`
_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from src.dashboard.db import (
    fetch_market_compare,
    fetch_market_coverage,
    fetch_market_history,
    fetch_market_period,
    fetch_released_bounds,
    fetch_services,
)


# ---------------------------------------------------------------------------
# Page Configuration & Executive Styling
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="NYC Mobility Market Landscape",
    page_icon="🗽",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
      .block-container {
        padding-top: 1.4rem;
        padding-bottom: 2rem;
        max-width: 1440px;
      }
      .context-banner {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.75rem;
        padding: 0.75rem 1.05rem;
        border-radius: 10px;
        border: 1px solid rgba(148, 163, 184, 0.35);
        background: rgba(248, 250, 252, 0.85);
        margin: 0.35rem 0 1.0rem 0;
        font-size: 0.90rem;
      }
      @media (prefers-color-scheme: dark) {
        .context-banner {
          background: rgba(30, 41, 59, 0.65);
          border-color: rgba(100, 116, 139, 0.45);
        }
      }
      .badge {
        display: inline-block;
        padding: 0.18rem 0.58rem;
        border-radius: 999px;
        font-size: 0.74rem;
        font-weight: 600;
        letter-spacing: 0.02em;
        margin-left: 0.35rem;
      }
      .badge-live { background: #DBEAFE; color: #1E40AF; }
      .badge-complete { background: #DCFCE7; color: #166534; }
      .badge-ytd { background: #FEF3C7; color: #92400E; }
      .badge-gap { background: #FEE2E2; color: #991B1B; }
      .kpi-note {
        font-size: 0.78rem;
        color: #64748B;
        margin-top: -0.45rem;
        margin-bottom: 0.4rem;
      }
      .section-caption {
        font-size: 0.82rem;
        color: #64748B;
        margin-top: -0.35rem;
        margin-bottom: 0.4rem;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


SERVICE_STYLE = {
    "HVFHV": {"short_label": "HVFHV", "color": "#3B82F6"},
    "YELLOW": {"short_label": "Yellow", "color": "#F59E0B"},
    "FHV": {"short_label": "FHV", "color": "#8B5CF6"},
    "GREEN": {"short_label": "Green", "color": "#10B981"},
}
FOCUS_TO_CODE = {
    "All Services": None,
    "HVFHV": "HVFHV",
    "Yellow": "YELLOW",
    "FHV": "FHV",
    "Green": "GREEN",
}
MONTH_NAMES = {
    1: "Jan", 2: "Feb", 3: "Mar", 4: "Apr", 5: "May", 6: "Jun",
    7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec",
}


# ---------------------------------------------------------------------------
# Formatting & Calendar Helpers (Display Only — Math Lives in PostgreSQL)
# ---------------------------------------------------------------------------
def fmt_compact(val: float | int | None, signed: bool = False) -> str:
    if val is None or pd.isna(val):
        return "N/A"
    sign = "+" if signed and val > 0 else ("-" if val < 0 else "")
    abs_v = abs(float(val))
    if abs_v >= 1e9:
        return f"{sign}{abs_v / 1e9:.2f}B"
    if abs_v >= 1e6:
        return f"{sign}{abs_v / 1e6:.2f}M"
    if abs_v >= 1e3:
        return f"{sign}{abs_v / 1e3:.1f}K"
    return f"{sign}{abs_v:,.0f}"


def fmt_int(val: float | int | None) -> str:
    if val is None or pd.isna(val):
        return "N/A"
    return f"{int(round(float(val))):,}"


def fmt_pct(val: float | None, signed: bool = True, suffix: str = "%") -> str:
    if val is None or pd.isna(val):
        return "N/A"
    prefix = "+" if signed and val > 0 else ""
    return f"{prefix}{float(val):.2f}{suffix}"


def hex_to_rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha:.2f})"


def month_bounds(year: int, month: int) -> tuple[dt.date, dt.date]:
    last_day = calendar.monthrange(year, month)[1]
    return dt.date(year, month, 1), dt.date(year, month, last_day)


def quarter_bounds(year: int, quarter: int) -> tuple[dt.date, dt.date]:
    m_start = (quarter - 1) * 3 + 1
    m_end = m_start + 2
    return month_bounds(year, m_start)[0], month_bounds(year, m_end)[1]


def format_bucket_label(bucket_date: dt.date, grain: str) -> str:
    if grain == "year":
        return str(bucket_date.year)
    if grain == "quarter":
        q = (bucket_date.month - 1) // 3 + 1
        return f"{bucket_date.year}-Q{q}"
    return f"{bucket_date.year}-{bucket_date.month:02d}"


def build_availability_from_coverage(coverage_df: pd.DataFrame) -> tuple[list[str], pd.DataFrame, pd.DataFrame, list[int], list[int]]:
    """Derive released complete months, complete 3-month quarters, and full years from gold.market_coverage."""
    ready = coverage_df[coverage_df["status"] == "READY"]
    month_counts = ready.groupby("source_month")["service_code"].nunique()
    released_months = sorted(month_counts[month_counts == 4].index.tolist())

    m_rows = [
        {"year": int(ym[:4]), "month": int(ym[5:7]), "year_month": ym}
        for ym in released_months
    ]
    complete_months_df = pd.DataFrame(m_rows, columns=["year", "month", "year_month"])

    q_rows = []
    if not complete_months_df.empty:
        for y, grp in complete_months_df.groupby("year"):
            m_set = set(grp["month"].tolist())
            for q in (1, 2, 3, 4):
                if {q * 3 - 2, q * 3 - 1, q * 3}.issubset(m_set):
                    q_rows.append({"year": int(y), "quarter": q})
    complete_quarters_df = pd.DataFrame(q_rows, columns=["year", "quarter"])

    available_years = sorted(complete_months_df["year"].unique().tolist()) if not complete_months_df.empty else []
    full_years = [
        int(y)
        for y in available_years
        if len(complete_months_df[complete_months_df["year"] == y]) == 12
    ]
    return released_months, complete_months_df, complete_quarters_df, available_years, full_years


# ---------------------------------------------------------------------------
# Load Metadata from Live PostgreSQL Gold Mart
# ---------------------------------------------------------------------------
try:
    services_df = fetch_services()
    coverage_df = fetch_market_coverage()
    min_released_date, max_released_date = fetch_released_bounds()
except Exception as exc:
    st.error(f"Could not connect to PostgreSQL Gold mart (`nyc_mobility.gold.*`): {exc}")
    st.stop()

if services_df.empty or min_released_date is None or max_released_date is None:
    st.warning("No released data found in `gold.fact_market_daily`. Run `build_market_landscape` first.")
    st.stop()

service_codes = services_df["service_code"].tolist()
service_meta = {
    r["service_code"]: {
        "service_name": r["service_name"],
        "service_group": r["service_group"],
        "short_label": SERVICE_STYLE[r["service_code"]]["short_label"],
        "color": SERVICE_STYLE[r["service_code"]]["color"],
    }
    for r in services_df.to_dict("records")
}

released_months, complete_months_df, complete_quarters_df, available_years, full_years = (
    build_availability_from_coverage(coverage_df)
)
expected_span_months = (
    (max_released_date.year - min_released_date.year) * 12
    + (max_released_date.month - min_released_date.month)
    + 1
)

# ---------------------------------------------------------------------------
# Sidebar: Live Status & Refresh Control
# ---------------------------------------------------------------------------
with st.sidebar:
    st.markdown("### Live Data Mart")
    st.success(f"Connected to `nyc_mobility.gold.*`\n\n**{len(released_months)}** released months\n\n`{min_released_date}` → `{max_released_date}`")
    if st.button("Refresh from PostgreSQL", width="stretch"):
        st.cache_data.clear()
        st.rerun()
    st.divider()
    st.caption(
        "Cache TTL is `60s`. Click **Refresh from PostgreSQL** right after running a new monthly ETL load."
    )


# ---------------------------------------------------------------------------
# Title & Top Horizontal Cascading Filter Bar
# ---------------------------------------------------------------------------
st.markdown("## 🗽 NYC Mobility Market Landscape")

f_col1, f_col2, f_col3 = st.columns([2.2, 3.2, 2.3])

with f_col1:
    time_view = (
        st.segmented_control(
            "Time View",
            options=["All Time", "Yearly", "Quarterly", "Monthly"],
            default="All Time",
            selection_mode="single",
        )
        or "All Time"
    )

with f_col3:
    service_focus_label = (
        st.segmented_control(
            "Service Focus (Highlight Only)",
            options=list(FOCUS_TO_CODE.keys()),
            default="All Services",
            selection_mode="single",
        )
        or "All Services"
    )
focused_code = FOCUS_TO_CODE[service_focus_label]

timeline_grain = "month"
highlight_range: tuple[dt.date, dt.date] | None = None
highlight_label = ""
curr_start: dt.date = min_released_date
curr_end: dt.date = max_released_date
comp_curr_start: dt.date = min_released_date
comp_curr_end: dt.date = max_released_date
comp_base_start: dt.date | None = None
comp_base_end: dt.date | None = None
comparison_title = ""
kpi_delta_caption = ""
is_partial_ytd = False
no_complete_period_msg: str | None = None

with f_col2:
    if time_view == "All Time":
        grain_label = (
            st.segmented_control(
                "Timeline Grain",
                options=["Yearly", "Quarterly", "Monthly"],
                default="Monthly",
                selection_mode="single",
            )
            or "Monthly"
        )
        timeline_grain = {"Yearly": "year", "Quarterly": "quarter", "Monthly": "month"}[grain_label]

        curr_start, curr_end = min_released_date, max_released_date
        if len(full_years) >= 2:
            y_first, y_last = full_years[0], full_years[-1]
            comp_base_start, comp_base_end = dt.date(y_first, 1, 1), dt.date(y_first, 12, 31)
            comp_curr_start, comp_curr_end = dt.date(y_last, 1, 1), dt.date(y_last, 12, 31)
            comparison_title = f"First Full Year ({y_first}) → Latest Full Year ({y_last})"
            kpi_delta_caption = f"Delta reflects {y_first} → {y_last} full-year shift"
        elif len(released_months) >= 2:
            fm, lm = complete_months_df.iloc[0], complete_months_df.iloc[-1]
            comp_base_start, comp_base_end = month_bounds(int(fm["year"]), int(fm["month"]))
            comp_curr_start, comp_curr_end = month_bounds(int(lm["year"]), int(lm["month"]))
            comparison_title = f"{fm['year_month']} → {lm['year_month']}"
            kpi_delta_caption = f"Delta reflects {fm['year_month']} → {lm['year_month']} shift"
        else:
            comparison_title = "Single period (no prior baseline)"

    elif time_view == "Yearly":
        timeline_grain = "year"
        default_y = full_years[-1] if full_years else available_years[-1]

        def fmt_year_opt(y: int) -> str:
            if y in full_years:
                return str(y)
            y_ms = complete_months_df[complete_months_df["year"] == y]["month"].sort_values().tolist()
            if not y_ms:
                return str(y)
            span = (
                f"{MONTH_NAMES[y_ms[0]]}–{MONTH_NAMES[y_ms[-1]]}"
                if y_ms[0] != y_ms[-1]
                else MONTH_NAMES[y_ms[0]]
            )
            return f"{y} (YTD: {span})"

        sel_year = st.selectbox(
            "Year",
            options=available_years,
            index=available_years.index(default_y),
            format_func=fmt_year_opt,
        )
        y_months = complete_months_df[complete_months_df["year"] == sel_year]["month"].sort_values().tolist()

        if sel_year in full_years:
            curr_start, curr_end = dt.date(sel_year, 1, 1), dt.date(sel_year, 12, 31)
            highlight_label = str(sel_year)
            prior_y = sel_year - 1
            if prior_y in full_years:
                comp_base_start, comp_base_end = dt.date(prior_y, 1, 1), dt.date(prior_y, 12, 31)
                comparison_title = f"{prior_y} → {sel_year}"
                kpi_delta_caption = f"vs. {prior_y}"
            else:
                comparison_title = f"{sel_year} (No prior year available)"
                kpi_delta_caption = "No prior year"
        else:
            is_partial_ytd = True
            m_min, m_max = int(y_months[0]), int(y_months[-1])
            curr_start, curr_end = month_bounds(sel_year, m_min)[0], month_bounds(sel_year, m_max)[1]
            span_txt = f"{MONTH_NAMES[m_min]}–{MONTH_NAMES[m_max]}" if m_min != m_max else MONTH_NAMES[m_min]
            highlight_label = f"{sel_year} (YTD: {span_txt})"
            prior_y = sel_year - 1
            prior_ms = set(complete_months_df[complete_months_df["year"] == prior_y]["month"].tolist())
            if set(range(m_min, m_max + 1)).issubset(prior_ms):
                comp_base_start, comp_base_end = month_bounds(prior_y, m_min)[0], month_bounds(prior_y, m_max)[1]
                comparison_title = f"{prior_y} (YTD: {span_txt}) → {sel_year} (YTD: {span_txt})"
                kpi_delta_caption = f"vs. matching {prior_y} ({span_txt})"
            else:
                comparison_title = f"{sel_year} (YTD: {span_txt}) — No matching prior YTD"
                kpi_delta_caption = "No matching prior YTD"

        comp_curr_start, comp_curr_end = curr_start, curr_end
        highlight_range = (curr_start, curr_end)

    elif time_view == "Quarterly":
        timeline_grain = "quarter"
        if complete_quarters_df.empty:
            no_complete_period_msg = "No complete 3-month quarters are released yet."
        else:
            q_years = sorted(complete_quarters_df["year"].unique().tolist())
            sub1, sub2, sub3 = st.columns([1.0, 1.0, 1.9])
            with sub1:
                sel_year = st.selectbox("Year", options=q_years, index=len(q_years) - 1, key="q_year")
            avail_q = sorted(complete_quarters_df[complete_quarters_df["year"] == sel_year]["quarter"].tolist())
            with sub2:
                sel_q = st.selectbox(
                    "Quarter",
                    options=avail_q,
                    index=len(avail_q) - 1,
                    format_func=lambda q: f"Q{q}",
                    key="q_num",
                )
            with sub3:
                comp_mode = (
                    st.segmented_control(
                        "Compare vs.",
                        options=["YoY", "QoQ"],
                        default="YoY",
                        format_func=lambda x: "Same Quarter Last Year (YoY)" if x == "YoY" else "Previous Quarter (QoQ)",
                        selection_mode="single",
                        key="q_comp",
                    )
                    or "YoY"
                )

            curr_start, curr_end = quarter_bounds(sel_year, sel_q)
            comp_curr_start, comp_curr_end = curr_start, curr_end
            highlight_range = (curr_start, curr_end)
            highlight_label = f"{sel_year}-Q{sel_q}"

            if comp_mode == "YoY":
                by, bq = sel_year - 1, sel_q
                tag = "YoY"
            else:
                by, bq = (sel_year - 1, 4) if sel_q == 1 else (sel_year, sel_q - 1)
                tag = "QoQ"

            b_exists = (
                (complete_quarters_df["year"] == by) & (complete_quarters_df["quarter"] == bq)
            ).any()
            if b_exists:
                comp_base_start, comp_base_end = quarter_bounds(by, bq)
                comparison_title = f"{by}-Q{bq} → {sel_year}-Q{sel_q} ({tag})"
                kpi_delta_caption = f"vs. {by}-Q{bq} ({tag})"
            else:
                comparison_title = f"{sel_year}-Q{sel_q} (No {tag} baseline)"
                kpi_delta_caption = f"No {tag} baseline"

    else:  # Monthly
        timeline_grain = "month"
        m_years = sorted(complete_months_df["year"].unique().tolist())
        sub1, sub2, sub3 = st.columns([1.0, 1.0, 1.9])
        with sub1:
            sel_year = st.selectbox("Year", options=m_years, index=len(m_years) - 1, key="m_year")
        avail_m = sorted(complete_months_df[complete_months_df["year"] == sel_year]["month"].tolist())
        with sub2:
            sel_m = st.selectbox(
                "Month",
                options=avail_m,
                index=len(avail_m) - 1,
                format_func=lambda m: MONTH_NAMES[m],
                key="m_num",
            )
        with sub3:
            comp_mode = (
                st.segmented_control(
                    "Compare vs.",
                    options=["YoY", "MoM"],
                    default="YoY",
                    format_func=lambda x: "Same Month Last Year (YoY)" if x == "YoY" else "Previous Month (MoM)",
                    selection_mode="single",
                    key="m_comp",
                )
                or "YoY"
            )

        curr_start, curr_end = month_bounds(sel_year, sel_m)
        comp_curr_start, comp_curr_end = curr_start, curr_end
        highlight_range = (curr_start, curr_end)
        highlight_label = f"{sel_year}-{sel_m:02d}"

        if comp_mode == "YoY":
            by, bm = sel_year - 1, sel_m
            tag = "YoY"
        else:
            by, bm = (sel_year - 1, 12) if sel_m == 1 else (sel_year, sel_m - 1)
            tag = "MoM"

        b_exists = (
            (complete_months_df["year"] == by) & (complete_months_df["month"] == bm)
        ).any()
        if b_exists:
            comp_base_start, comp_base_end = month_bounds(by, bm)
            comparison_title = f"{by}-{bm:02d} → {sel_year}-{sel_m:02d} ({tag})"
            kpi_delta_caption = f"vs. {by}-{bm:02d} ({tag})"
        else:
            comparison_title = f"{sel_year}-{sel_m:02d} (No {tag} baseline)"
            kpi_delta_caption = f"No {tag} baseline"


if no_complete_period_msg:
    st.warning(no_complete_period_msg)
    st.stop()


# ---------------------------------------------------------------------------
# Fetch Live Results from PostgreSQL Functions
# ---------------------------------------------------------------------------
period_df = fetch_market_period(curr_start, curr_end)
comp_df = fetch_market_compare(comp_curr_start, comp_curr_end, comp_base_start, comp_base_end)
hist_df = fetch_market_history(timeline_grain, min_released_date, max_released_date)

period_all = period_df[period_df["service_code"] == "ALL"].iloc[0]
comp_services_df = comp_df[comp_df["service_code"] != "ALL"].copy().reset_index(drop=True)
comp_all = comp_df[comp_df["service_code"] == "ALL"].iloc[0]

active_is_complete = bool(period_all["is_complete"])
has_complete_baseline = bool(comp_all["is_complete"]) and comp_base_start is not None


# ---------------------------------------------------------------------------
# Context Banner
# ---------------------------------------------------------------------------
if not active_is_complete:
    missing_mo = max(0, expected_span_months - len(released_months))
    comp_badge = f'<span class="badge badge-gap">Incomplete • {missing_mo} missing mo</span>'
elif is_partial_ytd:
    comp_badge = '<span class="badge badge-ytd">Partial YTD (Matched Baseline)</span>'
else:
    comp_badge = '<span class="badge badge-complete">Complete</span>'

base_range_html = (
    f"<strong>Baseline:</strong> {comp_base_start} → {comp_base_end}"
    if comp_base_start is not None and comp_base_end is not None
    else "<strong>Baseline:</strong> None available"
)
focus_html = (
    f" &nbsp;•&nbsp; <strong>Highlighted:</strong> {service_meta[focused_code]['service_name']} "
    f"(100% denominator preserved)"
    if focused_code
    else ""
)

st.markdown(
    f"""
    <div class="context-banner">
      <div>
        <strong>Active:</strong> {curr_start} → {curr_end}
        &nbsp;•&nbsp; {base_range_html}
        {focus_html}
      </div>
      <div>
        {comp_badge}
        <span class="badge badge-live">LIVE GOLD DATA</span>
      </div>
    </div>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Row 1 — 4 Snapshot KPI Cards (ALL Market)
# ---------------------------------------------------------------------------
kpi_span_label = (
    f"{int(period_all['calendar_days']):,} days • {len(released_months)} mo"
    if time_view == "All Time"
    else f"{int(period_all['calendar_days']):,} days"
)

k1, k2, k3, k4 = st.columns(4)
with k1:
    st.metric(
        label="Recorded Trips (ALL)",
        value=fmt_compact(period_all["recorded_trips"]),
        delta=(
            f"{fmt_pct(comp_all['trip_growth_pct'])} ({kpi_delta_caption})"
            if has_complete_baseline and time_view != "All Time"
            else (f"{len(released_months)} released mo" if time_view == "All Time" else "N/A")
        ),
        delta_color="normal" if has_complete_baseline and time_view != "All Time" else "off",
    )
with k2:
    st.metric(
        label="Avg Daily Trips (ALL)",
        value=fmt_compact(period_all["avg_daily_trips"]),
        delta=(
            f"{fmt_pct(comp_all['daily_growth_pct'])} {kpi_delta_caption}"
            if has_complete_baseline
            else "N/A"
        ),
        delta_color="normal" if has_complete_baseline else "off",
    )
with k3:
    net_val = comp_all["net_trips"]
    st.metric(
        label=(
            f"Net Trip Change ({comp_base_start.year} → {comp_curr_end.year})"
            if time_view == "All Time" and has_complete_baseline and comp_base_start is not None
            else "Net Trip Change"
        ),
        value=fmt_compact(net_val, signed=True) if has_complete_baseline else "N/A",
        delta=(
            f"{fmt_pct(comp_all['trip_growth_pct'])} {kpi_delta_caption}"
            if has_complete_baseline
            else "N/A"
        ),
        delta_color="normal" if has_complete_baseline else "off",
    )
with k4:
    st.metric(
        label="Active Calendar Span",
        value=kpi_span_label,
        delta=(
            "100% days covered"
            if active_is_complete
            else f"{len(released_months)}/{expected_span_months} months released"
        ),
        delta_color="off" if active_is_complete else "inverse",
    )

if time_view == "All Time" and kpi_delta_caption:
    st.markdown(
        f'<div class="kpi-note">ℹ️ Cumulative totals span all released dates; '
        f'deltas, Waterfall, and Table shifts reflect <strong>{comparison_title}</strong>.</div>',
        unsafe_allow_html=True,
    )

st.markdown("---")


# ---------------------------------------------------------------------------
# Row 2 — Timeline Visuals (Always Full History at Selected Grain)
# ---------------------------------------------------------------------------
hist_df["period_label"] = hist_df["bucket_start"].map(lambda d: format_bucket_label(d, timeline_grain))
hist_df["pct_change_vs_start"] = hist_df["daily_index"] - 100.0
all_labels_ordered = hist_df["period_label"].drop_duplicates().tolist()

t_left, t_right = st.columns(2)

with t_left:
    st.markdown("#### Historical Trend Line")
    line_metric = (
        st.segmented_control(
            "Trend Metric",
            options=["Avg Daily Trips", "Total Trips", "% Change vs Start"],
            default="Avg Daily Trips",
            selection_mode="single",
            key="line_metric",
            label_visibility="collapsed",
        )
        or "Avg Daily Trips"
    )

    metric_col_map = {
        "Avg Daily Trips": ("avg_daily_trips", "Trips / Day", ",.0f", ""),
        "Total Trips": ("recorded_trips", "Total Trips", ",.0f", ""),
        "% Change vs Start": ("pct_change_vs_start", "% Change vs Start", "+.2f", "%"),
    }
    y_col, y_title, y_fmt, y_suf = metric_col_map[line_metric]

    fig_line = go.Figure()
    for code in service_codes:
        meta = service_meta[code]
        sdf = hist_df[hist_df["service_code"] == code].sort_values("bucket_start")
        is_dimmed = focused_code is not None and code != focused_code
        line_alpha = 0.22 if is_dimmed else 1.0
        line_width = 1.6 if is_dimmed else (3.3 if focused_code == code else 2.4)

        fig_line.add_trace(
            go.Scatter(
                x=sdf["period_label"],
                y=sdf[y_col],
                name=meta["short_label"],
                mode="lines+markers" if timeline_grain == "year" or not active_is_complete else "lines",
                connectgaps=False,  # Explicit NULL gap buckets break lines cleanly
                line={"color": hex_to_rgba(meta["color"], line_alpha), "width": line_width},
                marker={"size": 7 if not is_dimmed else 4, "color": hex_to_rgba(meta["color"], line_alpha)},
                hovertemplate=(
                    f"<b>{meta['service_name']}</b><br>"
                    f"Period: %{{x}}<br>"
                    f"{y_title}: %{{y:{y_fmt}}}{y_suf}<extra></extra>"
                ),
            )
        )

    if highlight_range is not None:
        h_start, h_end = highlight_range
        active_labels = (
            hist_df[
                (hist_df["bucket_start"] >= h_start.replace(day=1))
                & (hist_df["bucket_start"] <= h_end)
            ]["period_label"]
            .drop_duplicates()
            .tolist()
        )
        if active_labels:
            x0_idx = all_labels_ordered.index(active_labels[0])
            x1_idx = all_labels_ordered.index(active_labels[-1])
            fig_line.add_vrect(
                x0=x0_idx - 0.45,
                x1=x1_idx + 0.45,
                fillcolor="rgba(59, 130, 246, 0.10)",
                line_width=1,
                line_color="rgba(59, 130, 246, 0.35)",
                annotation_text=highlight_label,
                annotation_position="top left",
                annotation_font={"size": 10, "color": "#2563EB"},
            )

    if line_metric == "% Change vs Start":
        fig_line.add_hline(
            y=0,
            line_dash="dot",
            line_color="rgba(100,116,139,0.65)",
            line_width=1.2,
            annotation_text="Start (0%)",
            annotation_position="bottom right",
            annotation_font={"size": 10, "color": "#64748B"},
        )

    fig_line.update_layout(
        height=390,
        margin={"l": 10, "r": 10, "t": 28, "b": 10},
        yaxis_title=y_title,
        xaxis_title=None,
        hovermode="x unified",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        xaxis={"showgrid": False, "type": "category"},
        yaxis={
            "gridcolor": "rgba(148,163,184,0.22)",
            "ticksuffix": "%" if line_metric == "% Change vs Start" else "",
        },
    )
    st.plotly_chart(fig_line, width="stretch")

with t_right:
    st.markdown("#### Market Share Stacked Columns")
    bar_mode = (
        st.segmented_control(
            "Share Mode",
            options=["100% Market Share", "Trip Volume"],
            default="100% Market Share",
            selection_mode="single",
            key="bar_mode",
            label_visibility="collapsed",
        )
        or "100% Market Share"
    )

    y_col_bar = "share_pct" if bar_mode == "100% Market Share" else "recorded_trips"
    y_title_bar = "Share (%)" if bar_mode == "100% Market Share" else "Recorded Trips"

    active_bar_labels: set[str] = set()
    if highlight_range is not None:
        h_start, h_end = highlight_range
        active_bar_labels = set(
            hist_df[
                (hist_df["bucket_start"] >= h_start.replace(day=1))
                & (hist_df["bucket_start"] <= h_end)
            ]["period_label"].tolist()
        )

    fig_bar = go.Figure()
    for code in service_codes:
        meta = service_meta[code]
        sdf = hist_df[hist_df["service_code"] == code].sort_values("bucket_start")
        svc_dim = focused_code is not None and code != focused_code

        colors = []
        for lbl in sdf["period_label"]:
            period_dim = bool(active_bar_labels) and lbl not in active_bar_labels
            if svc_dim and period_dim:
                alpha = 0.12
            elif svc_dim:
                alpha = 0.24
            elif period_dim:
                alpha = 0.45
            else:
                alpha = 0.95
            colors.append(hex_to_rgba(meta["color"], alpha))

        hover_fmt = ".2f" if bar_mode == "100% Market Share" else ",.0f"
        hover_suf = "%" if bar_mode == "100% Market Share" else " trips"
        fig_bar.add_trace(
            go.Bar(
                x=sdf["period_label"],
                y=sdf[y_col_bar],
                name=meta["short_label"],
                marker={"color": colors, "line": {"width": 0}},
                hovertemplate=(
                    f"<b>{meta['service_name']}</b><br>"
                    f"Period: %{{x}}<br>"
                    f"{y_title_bar}: %{{y:{hover_fmt}}}{hover_suf}<extra></extra>"
                ),
            )
        )

    fig_bar.update_layout(
        barmode="stack",
        height=390,
        margin={"l": 10, "r": 10, "t": 28, "b": 10},
        yaxis_title=y_title_bar,
        xaxis_title=None,
        hovermode="x unified",
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.02, "xanchor": "left", "x": 0},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
        xaxis={"showgrid": False, "type": "category"},
        yaxis={
            "gridcolor": "rgba(148,163,184,0.22)",
            "range": [0, 100.5] if bar_mode == "100% Market Share" else None,
        },
    )
    st.plotly_chart(fig_bar, width="stretch")

st.markdown("---")


# ---------------------------------------------------------------------------
# Row 3 — Comparison Visuals (Per-Bar Highlight-Only Waterfall + Styled Table)
# ---------------------------------------------------------------------------
c_left, c_right = st.columns([1.05, 1.35])

with c_left:
    st.markdown("#### Growth Waterfall")
    wf_focus_note = (
        f" • Highlighting <strong>{service_meta[focused_code]['short_label']}</strong> (totals unchanged)"
        if focused_code
        else ""
    )
    st.markdown(f'<div class="section-caption">{comparison_title}{wf_focus_note}</div>', unsafe_allow_html=True)

    if not has_complete_baseline:
        st.info("No complete prior baseline period exists for this selection, so growth decomposition is `N/A`.")
    else:
        prior_label = (
            f"Prior ({comp_base_start.strftime('%b %y')}–{comp_base_end.strftime('%b %y')})"
            if is_partial_ytd
            else "Prior Total (ALL)"
        )
        prior_all_trips = float(comp_all["prior_trips"])
        curr_all_trips = float(comp_all["recorded_trips"])

        wf_labels = [prior_label] + [service_meta[c]["short_label"] for c in service_codes] + ["Current Total (ALL)"]
        wf_bases: list[float] = [0.0]
        wf_heights: list[float] = [prior_all_trips]
        wf_end_levels: list[float] = [prior_all_trips]
        wf_text: list[str] = [fmt_compact(prior_all_trips)]
        wf_text_colors: list[str] = ["rgba(100,116,139,0.75)" if focused_code else "#334155"]
        wf_fill_colors: list[str] = [hex_to_rgba("#334155", 0.35 if focused_code else 0.92)]
        wf_line_colors: list[str] = ["rgba(51,65,85,0.25)" if focused_code else "rgba(51,65,85,0.95)"]
        wf_line_widths: list[float] = [0.0]
        wf_hover: list[str] = [
            f"<b>{prior_label}</b><br>Recorded Trips: {fmt_int(prior_all_trips)}"
        ]

        running = prior_all_trips
        all_levels = [prior_all_trips]
        for r in comp_services_df.to_dict("records"):
            code = r["service_code"]
            delta = float(r["net_trips"])
            base_y = running if delta >= 0 else running + delta
            height_y = abs(delta)
            running += delta
            all_levels.append(running)

            is_focused_bar = focused_code == code
            is_dimmed_bar = focused_code is not None and not is_focused_bar
            dir_hex = "#10B981" if delta >= 0 else "#EF4444"

            wf_bases.append(base_y)
            wf_heights.append(height_y)
            wf_end_levels.append(running)
            wf_text.append(
                f"<b>{fmt_compact(delta, signed=True)}</b>" if is_focused_bar else fmt_compact(delta, signed=True)
            )
            wf_text_colors.append(
                service_meta[code]["color"]
                if is_focused_bar
                else ("rgba(100,116,139,0.40)" if is_dimmed_bar else dir_hex)
            )
            wf_fill_colors.append(
                hex_to_rgba(dir_hex, 0.18 if is_dimmed_bar else (1.0 if is_focused_bar else 0.90))
            )
            wf_line_colors.append(service_meta[code]["color"] if is_focused_bar else "rgba(0,0,0,0)")
            wf_line_widths.append(2.5 if is_focused_bar else 0.0)
            wf_hover.append(
                f"<b>{r['service_name']}</b><br>"
                f"Net Trips: {fmt_compact(delta, signed=True)} ({fmt_int(delta)})<br>"
                f"Contribution to Market Growth: {fmt_pct(r['contribution_pp'], suffix=' pp')}"
            )

        all_levels.append(curr_all_trips)
        wf_bases.append(0.0)
        wf_heights.append(curr_all_trips)
        wf_end_levels.append(curr_all_trips)
        wf_text.append(fmt_compact(curr_all_trips))
        wf_text_colors.append("rgba(100,116,139,0.75)" if focused_code else "#334155")
        wf_fill_colors.append(hex_to_rgba("#334155", 0.35 if focused_code else 0.92))
        wf_line_colors.append("rgba(51,65,85,0.25)" if focused_code else "rgba(51,65,85,0.95)")
        wf_line_widths.append(0.0)
        wf_hover.append(
            f"<b>Current Total (ALL)</b><br>"
            f"Recorded Trips: {fmt_int(curr_all_trips)}<br>"
            f"ALL Net Change: {fmt_compact(comp_all['net_trips'], signed=True)} ({fmt_pct(comp_all['trip_growth_pct'])})"
        )

        connectors = [
            {
                "type": "line",
                "x0": idx + 0.35,
                "x1": idx + 0.65,
                "y0": wf_end_levels[idx],
                "y1": wf_end_levels[idx],
                "xref": "x",
                "yref": "y",
                "line": {"color": "rgba(100,116,139,0.45)", "width": 1.2, "dash": "dot"},
            }
            for idx in range(len(wf_labels) - 1)
        ]

        fig_wf = go.Figure(
            go.Bar(
                x=list(range(len(wf_labels))),
                y=wf_heights,
                base=wf_bases,
                width=0.70,
                text=wf_text,
                textposition="outside",
                textfont={"color": wf_text_colors, "size": 11},
                hovertext=wf_hover,
                hoverinfo="text",
                marker={
                    "color": wf_fill_colors,
                    "line": {"color": wf_line_colors, "width": wf_line_widths},
                },
                cliponaxis=False,
            )
        )

        y_min = min(all_levels)
        y_max = max(all_levels)
        span = max(y_max - y_min, y_max * 0.08)
        fig_wf.update_layout(
            height=360,
            margin={"l": 10, "r": 10, "t": 26, "b": 10},
            yaxis_title="Recorded Trips",
            yaxis={"range": [max(0, y_min - span * 0.65), y_max + span * 0.45], "gridcolor": "rgba(148,163,184,0.22)"},
            xaxis={
                "showgrid": False,
                "tickmode": "array",
                "tickvals": list(range(len(wf_labels))),
                "ticktext": wf_labels,
            },
            shapes=connectors,
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            showlegend=False,
        )
        st.plotly_chart(fig_wf, width="stretch")

with c_right:
    st.markdown("#### Service Performance Table")
    tbl_focus_note = (
        f" • Highlighting <strong>{service_meta[focused_code]['short_label']}</strong> (all 4 rows kept for 100% denominator)"
        if focused_code
        else ""
    )
    st.markdown(
        f'<div class="section-caption">4 core services + separate synthetic <code>ALL</code> row • {comparison_title}{tbl_focus_note}</div>',
        unsafe_allow_html=True,
    )

    def format_perf_table(df_rows: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "Service": df_rows["service_name"],
                "Group": df_rows["service_group"],
                "Recorded Trips": df_rows["recorded_trips"].map(fmt_compact),
                "Avg Trips/Day": df_rows["avg_daily_trips"].map(fmt_compact),
                "Trip Growth %": df_rows["trip_growth_pct"].map(lambda v: fmt_pct(v)),
                "Daily Growth %": df_rows["daily_growth_pct"].map(lambda v: fmt_pct(v)),
                "Market Share %": df_rows["share_pct"].map(lambda v: fmt_pct(v, signed=False)),
                "Share Change (pp)": df_rows["share_change_pp"].map(lambda v: fmt_pct(v, suffix=" pp")),
            }
        )

    perf_display = format_perf_table(comp_services_df)
    if focused_code is not None:
        svc_codes_order = comp_services_df["service_code"].tolist()
        highlight_bg = hex_to_rgba(service_meta[focused_code]["color"], 0.18)

        def style_focus_row(row: pd.Series) -> list[str]:
            if svc_codes_order[row.name] == focused_code:
                return [f"background-color: {highlight_bg}; font-weight: 700;"] * len(row)
            return ["color: rgba(148, 163, 184, 0.55);"] * len(row)

        perf_display_obj = perf_display.reset_index(drop=True).style.apply(style_focus_row, axis=1)
    else:
        perf_display_obj = perf_display

    st.dataframe(perf_display_obj, hide_index=True, width="stretch")

    st.caption("**ALL Total Market Row** *(computed synthetically in PostgreSQL `gold.market_compare`)*")
    st.dataframe(
        format_perf_table(comp_df[comp_df["service_code"] == "ALL"]),
        hide_index=True,
        width="stretch",
    )


# ---------------------------------------------------------------------------
# Row 4 — Collapsible Reconciliation & Release Coverage Audit
# ---------------------------------------------------------------------------
with st.expander("🔍 Reconciliation & Release Audit", expanded=False):
    tab_math, tab_cov = st.tabs(["Math Checks", "Monthly Release Audit (gold.market_coverage)"])

    with tab_math:
        sum_shares = float(comp_services_df["share_pct"].sum())
        share_ok = abs(sum_shares - 100.0) < 1e-6

        checks = [
            {
                "Check": "Sum of Shares == 100.00%",
                "Left Side": f"{sum_shares:.6f}%",
                "Target (ALL)": "100.000000%",
                "Status": "PASS" if share_ok else "FAIL",
            }
        ]

        if has_complete_baseline:
            sum_net = int(comp_services_df["net_trips"].sum())
            all_net = int(comp_all["net_trips"])
            sum_share_chg = float(comp_services_df["share_change_pp"].sum())
            sum_contrib = float(comp_services_df["contribution_pp"].sum())
            all_growth = float(comp_all["trip_growth_pct"])

            checks.extend(
                [
                    {
                        "Check": "Sum of Net Trips == ALL Net Trips",
                        "Left Side": f"{sum_net:,}",
                        "Target (ALL)": f"{all_net:,}",
                        "Status": "PASS" if sum_net == all_net else "FAIL",
                    },
                    {
                        "Check": "Sum of Share Change == 0.00 pp",
                        "Left Side": f"{sum_share_chg:+.6f} pp",
                        "Target (ALL)": "0.000000 pp",
                        "Status": "PASS" if abs(sum_share_chg) < 1e-6 else "FAIL",
                    },
                    {
                        "Check": "Sum of Contribution pp == ALL Trip Growth %",
                        "Left Side": f"{sum_contrib:+.6f} pp",
                        "Target (ALL)": f"{all_growth:+.6f}%",
                        "Status": "PASS" if abs(sum_contrib - all_growth) < 1e-6 else "FAIL",
                    },
                ]
            )
        else:
            checks.append(
                {
                    "Check": "Delta Checks (Net Trips / Share Change / Contribution)",
                    "Left Side": "N/A",
                    "Target (ALL)": "No complete baseline period",
                    "Status": "SKIP",
                }
            )

        st.dataframe(pd.DataFrame(checks), hide_index=True, width="stretch")
        st.caption(
            f"Comparison window: `{comp_curr_start}` → `{comp_curr_end}` "
            f"(`calendar_days={int(comp_all['calendar_days'])}`, `is_complete={bool(comp_all['is_complete'])}`)"
        )

    with tab_cov:
        st.dataframe(coverage_df, hide_index=True, width="stretch")
