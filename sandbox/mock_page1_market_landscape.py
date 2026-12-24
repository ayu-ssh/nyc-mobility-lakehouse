"""
Standalone Streamlit prototype for Page 1: NYC Mobility Market Landscape.

Lives strictly inside sandbox/ so it can be edited or deleted with `rm -rf sandbox/`
without touching any Bronze, Silver, Gold, Airflow, or PostgreSQL files.
"""

from __future__ import annotations

import datetime as dt
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st


# ---------------------------------------------------------------------------
# Page Configuration & Light Executive Styling
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="NYC Mobility Market Landscape (Mock Prototype)",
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
      .badge-mock { background: #E0E7FF; color: #3730A3; }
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


# ---------------------------------------------------------------------------
# Dimension Table: dim_service (exact colors & order)
# ---------------------------------------------------------------------------
DIM_SERVICE = pd.DataFrame(
    [
        {
            "service_code": "HVFHV",
            "service_name": "High-Volume FHV (Uber/Lyft)",
            "short_label": "HVFHV",
            "service_group": "For-Hire",
            "color": "#3B82F6",
            "sort_order": 1,
        },
        {
            "service_code": "YELLOW",
            "service_name": "Yellow Taxi",
            "short_label": "Yellow",
            "service_group": "Taxi",
            "color": "#F59E0B",
            "sort_order": 2,
        },
        {
            "service_code": "FHV",
            "service_name": "Standard FHV",
            "short_label": "FHV",
            "service_group": "For-Hire",
            "color": "#8B5CF6",
            "sort_order": 3,
        },
        {
            "service_code": "GREEN",
            "service_name": "Green Taxi",
            "short_label": "Green",
            "service_group": "Taxi",
            "color": "#10B981",
            "sort_order": 4,
        },
    ]
)

SERVICE_CODES = DIM_SERVICE["service_code"].tolist()
SERVICE_META = DIM_SERVICE.set_index("service_code").to_dict("index")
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
PILOT_MONTHS = ["2024-12", "2025-01", "2026-01"]


# ---------------------------------------------------------------------------
# Mock Data Generator: fact_market_daily(pickup_date, service_code, recorded_trips)
# Strictly excludes synthetic ALL row!
# ---------------------------------------------------------------------------
@st.cache_data
def generate_mock_fact_daily(seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2023-01-01", "2026-10-31", freq="D")
    n = len(dates)

    years_elapsed = ((dates - dates[0]).days / 365.25).to_numpy()
    month = dates.month.to_numpy()
    dow = dates.dayofweek.to_numpy()  # Mon=0 .. Sun=6

    # Seasonal profiles (indexed 1..12)
    hvfhv_season = np.array([0.0, 0.92, 0.96, 1.00, 1.01, 1.02, 0.99, 0.96, 0.98, 1.03, 1.05, 1.04, 1.08])
    yellow_season = np.array([0.0, 0.90, 0.94, 1.00, 1.02, 1.04, 0.98, 0.92, 0.93, 1.04, 1.08, 1.06, 1.12])
    fhv_season = np.array([0.0, 0.96, 0.98, 1.00, 1.01, 1.01, 1.00, 0.99, 0.99, 1.01, 1.02, 1.01, 1.03])
    green_season = np.array([0.0, 0.95, 0.97, 1.00, 1.02, 1.03, 1.00, 0.95, 0.94, 1.01, 1.04, 1.03, 1.06])

    # Day-of-week multipliers (Mon..Sun)
    hvfhv_dow = np.array([0.90, 0.93, 0.97, 1.02, 1.13, 1.16, 0.97])
    yellow_dow = np.array([0.95, 1.03, 1.07, 1.09, 1.06, 0.96, 0.84])
    fhv_dow = np.array([1.00, 1.02, 1.02, 1.02, 1.01, 0.97, 0.96])
    green_dow = np.array([0.96, 1.00, 1.03, 1.05, 1.06, 0.99, 0.91])

    specs = [
        ("HVFHV", 640_000.0, 0.040, hvfhv_season, hvfhv_dow, 0.032),
        ("YELLOW", 108_000.0, 0.025, yellow_season, yellow_dow, 0.042),
        ("FHV", 63_000.0, -0.015, fhv_season, fhv_dow, 0.025),
        ("GREEN", 1_800.0, -0.050, green_season, green_dow, 0.048),
    ]

    frames = []
    for code, base, growth_rate, season_arr, dow_arr, noise_std in specs:
        trend = (1.0 + growth_rate) ** years_elapsed
        noise = rng.normal(1.0, noise_std, size=n)
        trips = np.clip(np.round(base * trend * season_arr[month] * dow_arr[dow] * noise), 100, None).astype("int64")
        frames.append(
            pd.DataFrame(
                {
                    "pickup_date": dates,
                    "service_code": code,
                    "recorded_trips": trips,
                }
            )
        )

    fact = pd.concat(frames, ignore_index=True)
    fact["year_month"] = fact["pickup_date"].dt.strftime("%Y-%m")
    fact["year"] = fact["pickup_date"].dt.year
    fact["quarter"] = fact["pickup_date"].dt.quarter
    fact["month"] = fact["pickup_date"].dt.month
    return fact


# ---------------------------------------------------------------------------
# Formatting & Math Helpers (exact float math matching Page 1 SQL spec)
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
    return f"{int(round(val)):,}"


def fmt_pct(val: float | None, signed: bool = True, suffix: str = "%") -> str:
    if val is None or pd.isna(val):
        return "N/A"
    prefix = "+" if signed and val > 0 else ""
    return f"{prefix}{val:.2f}{suffix}"


def calendar_days_between(start_date: pd.Timestamp, end_date: pd.Timestamp) -> int:
    return int((end_date.normalize() - start_date.normalize()).days) + 1


def hex_to_rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha:.2f})"


def period_bounds(year: int, grain: str, quarter: int | None = None, month: int | None = None) -> tuple[pd.Timestamp, pd.Timestamp]:
    if grain == "Yearly":
        return pd.Timestamp(year, 1, 1), pd.Timestamp(year, 12, 31)
    if grain == "Quarterly":
        assert quarter is not None
        m_start = (quarter - 1) * 3 + 1
        start = pd.Timestamp(year, m_start, 1)
        end = start + pd.DateOffset(months=3) - pd.Timedelta(days=1)
        return start, end
    assert month is not None
    start = pd.Timestamp(year, month, 1)
    end = start + pd.DateOffset(months=1) - pd.Timedelta(days=1)
    return start, end


def expected_months_in_span(start: pd.Timestamp, end: pd.Timestamp) -> list[str]:
    return [d.strftime("%Y-%m") for d in pd.date_range(start.replace(day=1), end.replace(day=1), freq="MS")]


def compute_period_slice(fact: pd.DataFrame, start: pd.Timestamp, end: pd.Timestamp) -> dict:
    """Aggregate one [start, end] date span strictly from fact_market_daily."""
    cal_days = calendar_days_between(start, end)
    exp_months = expected_months_in_span(start, end)
    sub = fact[(fact["pickup_date"] >= start) & (fact["pickup_date"] <= end)]

    obs_days = int(sub["pickup_date"].nunique()) if not sub.empty else 0
    obs_months = sorted(sub["year_month"].unique().tolist()) if not sub.empty else []
    missing_months = [m for m in exp_months if m not in obs_months]

    by_svc = sub.groupby("service_code")["recorded_trips"].sum().to_dict() if not sub.empty else {}
    service_trips = {code: float(by_svc.get(code, 0.0)) for code in SERVICE_CODES}
    market_total = float(sum(service_trips.values()))
    avg_daily_total = market_total / cal_days if cal_days > 0 else 0.0
    service_share = {
        code: (100.0 * service_trips[code] / market_total if market_total > 0 else 0.0)
        for code in SERVICE_CODES
    }
    service_avg_daily = {
        code: (service_trips[code] / cal_days if cal_days > 0 else 0.0)
        for code in SERVICE_CODES
    }

    return {
        "start": start,
        "end": end,
        "calendar_days": cal_days,
        "expected_months": len(exp_months),
        "observed_days": obs_days,
        "observed_months": len(obs_months),
        "missing_months": missing_months,
        "is_complete": len(missing_months) == 0 and obs_days == cal_days,
        "market_total": market_total,
        "avg_daily_total": avg_daily_total,
        "service_trips": service_trips,
        "service_avg_daily": service_avg_daily,
        "service_share": service_share,
    }


def compute_comparison_metrics(cur: dict, base: dict | None) -> tuple[pd.DataFrame, dict]:
    """Compute exact 4-service comparison rows + synthetic ALL summary row."""
    rows = []
    for code in SERVICE_CODES:
        meta = SERVICE_META[code]
        t_val = cur["service_trips"][code]
        avg_t = cur["service_avg_daily"][code]
        share_t = cur["service_share"][code]

        if base is not None and base["market_total"] > 0:
            b_val = base["service_trips"][code]
            avg_b = base["service_avg_daily"][code]
            share_b = base["service_share"][code]
            net_trips = t_val - b_val
            trip_growth = (100.0 * (t_val - b_val) / b_val) if b_val > 0 else np.nan
            daily_growth = (100.0 * (avg_t - avg_b) / avg_b) if avg_b > 0 else np.nan
            share_change_pp = share_t - share_b
            contribution_pp = 100.0 * (t_val - b_val) / base["market_total"]
        else:
            b_val = np.nan
            net_trips = np.nan
            trip_growth = np.nan
            daily_growth = np.nan
            share_change_pp = np.nan
            contribution_pp = np.nan

        rows.append(
            {
                "service_code": code,
                "Service": meta["service_name"],
                "Group": meta["service_group"],
                "Recorded Trips": t_val,
                "Prior Trips": b_val,
                "Avg Trips/Day": avg_t,
                "Net Trips": net_trips,
                "Trip Growth %": trip_growth,
                "Daily Growth %": daily_growth,
                "Market Share %": share_t,
                "Share Change (pp)": share_change_pp,
                "Contribution (pp)": contribution_pp,
            }
        )

    all_t = cur["market_total"]
    all_avg_t = cur["avg_daily_total"]
    if base is not None and base["market_total"] > 0:
        all_b = base["market_total"]
        all_avg_b = base["avg_daily_total"]
        all_summary = {
            "service_code": "ALL",
            "Service": "ALL (Total Market)",
            "Group": "Market",
            "Recorded Trips": all_t,
            "Prior Trips": all_b,
            "Avg Trips/Day": all_avg_t,
            "Net Trips": all_t - all_b,
            "Trip Growth %": 100.0 * (all_t - all_b) / all_b,
            "Daily Growth %": 100.0 * (all_avg_t - all_avg_b) / all_avg_b,
            "Market Share %": 100.0 if all_t > 0 else 0.0,
            "Share Change (pp)": 0.0,
            "Contribution (pp)": 100.0 * (all_t - all_b) / all_b,
        }
    else:
        all_summary = {
            "service_code": "ALL",
            "Service": "ALL (Total Market)",
            "Group": "Market",
            "Recorded Trips": all_t,
            "Prior Trips": np.nan,
            "Avg Trips/Day": all_avg_t,
            "Net Trips": np.nan,
            "Trip Growth %": np.nan,
            "Daily Growth %": np.nan,
            "Market Share %": 100.0 if all_t > 0 else 0.0,
            "Share Change (pp)": np.nan,
            "Contribution (pp)": np.nan,
        }

    return pd.DataFrame(rows), all_summary


def build_full_timeline(fact: pd.DataFrame, grain: str) -> pd.DataFrame:
    """
    Build a continuous timeline grid from min to max fact month so missing months
    become explicit NaN rows (breaking lines cleanly with connectgaps=False).
    """
    min_ym = fact["pickup_date"].min().replace(day=1)
    max_ym = fact["pickup_date"].max().replace(day=1)

    if grain == "Yearly":
        years = list(range(min_ym.year, max_ym.year + 1))
        buckets = []
        for y in years:
            s, e = pd.Timestamp(y, 1, 1), pd.Timestamp(y, 12, 31)
            buckets.append((str(y), s, e, calendar_days_between(s, e)))
    elif grain == "Quarterly":
        q_starts = pd.date_range(
            pd.Timestamp(min_ym.year, ((min_ym.month - 1) // 3) * 3 + 1, 1),
            pd.Timestamp(max_ym.year, ((max_ym.month - 1) // 3) * 3 + 1, 1),
            freq="QS",
        )
        buckets = []
        for s in q_starts:
            e = s + pd.DateOffset(months=3) - pd.Timedelta(days=1)
            q = (s.month - 1) // 3 + 1
            buckets.append((f"{s.year}-Q{q}", s, e, calendar_days_between(s, e)))
    else:  # Monthly
        m_starts = pd.date_range(min_ym, max_ym, freq="MS")
        buckets = []
        for s in m_starts:
            e = s + pd.DateOffset(months=1) - pd.Timedelta(days=1)
            buckets.append((s.strftime("%Y-%m"), s, e, calendar_days_between(s, e)))

    records = []
    for label, s, e, cal_days in buckets:
        sub = fact[(fact["pickup_date"] >= s) & (fact["pickup_date"] <= e)]
        obs_days = int(sub["pickup_date"].nunique()) if not sub.empty else 0
        has_data = not sub.empty
        is_complete = obs_days == cal_days
        by_svc = sub.groupby("service_code")["recorded_trips"].sum().to_dict() if has_data else {}
        market_total = float(sum(by_svc.values())) if has_data else np.nan
        eff_days = obs_days if (has_data and not is_complete) else cal_days

        for code in SERVICE_CODES:
            val = float(by_svc.get(code, 0.0)) if has_data else np.nan
            avg_d = (val / eff_days) if has_data and eff_days > 0 else np.nan
            share = (100.0 * val / market_total) if (has_data and market_total and market_total > 0) else np.nan
            records.append(
                {
                    "period_label": label,
                    "period_start": s,
                    "period_end": e,
                    "calendar_days": cal_days,
                    "observed_days": obs_days,
                    "is_complete": is_complete,
                    "service_code": code,
                    "recorded_trips": val,
                    "avg_daily_trips": avg_d,
                    "market_total": market_total,
                    "share_pct": share,
                }
            )

    tl = pd.DataFrame(records)
    # Daily Index (Base = 100 at first non-null complete bucket per service)
    tl["daily_index"] = np.nan
    for code in SERVICE_CODES:
        mask = (tl["service_code"] == code) & tl["avg_daily_trips"].notna() & (tl["avg_daily_trips"] > 0)
        if mask.any():
            base_val = tl.loc[mask, "avg_daily_trips"].iloc[0]
            tl.loc[mask, "daily_index"] = 100.0 * tl.loc[mask, "avg_daily_trips"] / base_val
    return tl


# ---------------------------------------------------------------------------
# Sidebar: Pilot Gap Simulation Toggle
# ---------------------------------------------------------------------------
with st.sidebar:
    st.markdown("### Prototype Controls")
    simulate_pilot_gap = st.toggle(
        "Simulate Pilot Gap (Only Dec 24, Jan 25, Jan 26)",
        value=False,
        help=(
            "Filters the mock fact table to only 2024-12, 2025-01, and 2026-01 "
            "to verify gap flags and broken trend lines (connectgaps=False)."
        ),
    )
    st.divider()
    st.caption(
        "**Data source:** Synthetic in-memory star schema (`fact_market_daily`, seed `42`). "
        "No connection to MinIO, Airflow, or PostgreSQL."
    )
    st.caption(
        "**Sandbox isolation:** Delete `sandbox/` anytime without affecting main project files."
    )


# ---------------------------------------------------------------------------
# Load Mock Fact Table
# ---------------------------------------------------------------------------
full_fact = generate_mock_fact_daily(seed=42)
if simulate_pilot_gap:
    fact_df = full_fact[full_fact["year_month"].isin(PILOT_MONTHS)].copy()
else:
    fact_df = full_fact.copy()

# Determine available complete months & quarters dynamically from fact_df
month_obs = (
    fact_df.groupby(["year", "month", "year_month"], as_index=False)["pickup_date"]
    .nunique()
    .rename(columns={"pickup_date": "obs_days"})
)
month_obs["cal_days"] = [
    calendar_days_between(*period_bounds(int(r.year), "Monthly", month=int(r.month)))
    for r in month_obs.itertuples()
]
month_obs["is_complete"] = month_obs["obs_days"] == month_obs["cal_days"]
complete_months_df = month_obs[month_obs["is_complete"]].sort_values(["year", "month"])

# Complete 3-month quarters
q_records = []
for y, grp in complete_months_df.groupby("year"):
    m_set = set(grp["month"].tolist())
    for q in (1, 2, 3, 4):
        req = {q * 3 - 2, q * 3 - 1, q * 3}
        if req.issubset(m_set):
            q_records.append({"year": int(y), "quarter": q})
complete_quarters_df = pd.DataFrame(q_records) if q_records else pd.DataFrame(columns=["year", "quarter"])

available_years = sorted(fact_df["year"].unique().tolist())
full_years = [
    int(y) for y in available_years
    if len(complete_months_df[complete_months_df["year"] == y]) == 12
]


# ---------------------------------------------------------------------------
# Title & Top Horizontal Cascading Filter Bar
# ---------------------------------------------------------------------------
st.markdown("## 🗽 NYC Mobility Market Landscape")

f_col1, f_col2, f_col3 = st.columns([2.2, 3.2, 2.3])

with f_col1:
    time_view = st.segmented_control(
        "Time View",
        options=["All Time", "Yearly", "Quarterly", "Monthly"],
        default="All Time",
        selection_mode="single",
    ) or "All Time"

with f_col3:
    service_focus_label = st.segmented_control(
        "Service Focus (Highlight Only)",
        options=list(FOCUS_TO_CODE.keys()),
        default="All Services",
        selection_mode="single",
    ) or "All Services"
focused_code = FOCUS_TO_CODE[service_focus_label]

# Initialize selection defaults
selected_compare_label = ""
timeline_grain = "Monthly"
highlight_range: tuple[pd.Timestamp, pd.Timestamp] | None = None
highlight_label = ""
cur_slice: dict | None = None
base_slice: dict | None = None
kpi_delta_caption = ""
comparison_title = ""
no_complete_period_msg: str | None = None

with f_col2:
    if time_view == "All Time":
        timeline_grain = st.segmented_control(
            "Timeline Grain",
            options=["Yearly", "Quarterly", "Monthly"],
            default="Monthly",
            selection_mode="single",
        ) or "Monthly"

        all_start = fact_df["pickup_date"].min()
        all_end = fact_df["pickup_date"].max()
        cur_slice = compute_period_slice(fact_df, all_start, all_end)

        if len(full_years) >= 2:
            y_first, y_last = full_years[0], full_years[-1]
            comp_cur = compute_period_slice(fact_df, *period_bounds(y_last, "Yearly"))
            comp_base = compute_period_slice(fact_df, *period_bounds(y_first, "Yearly"))
            comparison_title = f"First Full Year ({y_first}) → Latest Full Year ({y_last})"
            kpi_delta_caption = f"Delta reflects {y_first} → {y_last} full-year shift"
        elif len(complete_months_df) >= 2:
            first_m = complete_months_df.iloc[0]
            last_m = complete_months_df.iloc[-1]
            comp_cur = compute_period_slice(fact_df, *period_bounds(int(last_m.year), "Monthly", month=int(last_m.month)))
            comp_base = compute_period_slice(fact_df, *period_bounds(int(first_m.year), "Monthly", month=int(first_m.month)))
            comparison_title = f"{first_m.year_month} → {last_m.year_month} (Pilot Months)"
            kpi_delta_caption = f"Delta reflects {first_m.year_month} → {last_m.year_month} shift"
        else:
            comp_cur = cur_slice
            comp_base = None
            comparison_title = "Single period (no prior baseline)"

    elif time_view == "Yearly":
        timeline_grain = "Yearly"
        default_y = full_years[-1] if full_years else available_years[-1]
        sel_year = st.selectbox(
            "Year",
            options=available_years,
            index=available_years.index(default_y),
            format_func=lambda y: (
                f"{y} (YTD: {MONTH_NAMES[int(complete_months_df[complete_months_df['year']==y]['month'].min())]}–"
                f"{MONTH_NAMES[int(complete_months_df[complete_months_df['year']==y]['month'].max())]})"
                if (y not in full_years and len(complete_months_df[complete_months_df["year"] == y]) > 0)
                else str(y)
            ),
        )
        y_months = complete_months_df[complete_months_df["year"] == sel_year]["month"].sort_values().tolist()
        if sel_year in full_years:
            c_start, c_end = period_bounds(sel_year, "Yearly")
            highlight_label = str(sel_year)
            prior_y = sel_year - 1
            if prior_y in available_years:
                b_start, b_end = period_bounds(prior_y, "Yearly")
                base_slice = compute_period_slice(fact_df, b_start, b_end)
                comparison_title = f"{prior_y} → {sel_year}"
                kpi_delta_caption = f"vs. {prior_y}"
            else:
                comparison_title = f"{sel_year} (No prior year available)"
                kpi_delta_caption = "No prior year"
        elif y_months:
            # Partial YTD year (e.g., 2026 Jan–Oct vs 2025 Jan–Oct)
            m_min, m_max = y_months[0], y_months[-1]
            c_start = period_bounds(sel_year, "Monthly", month=m_min)[0]
            c_end = period_bounds(sel_year, "Monthly", month=m_max)[1]
            span_txt = f"{MONTH_NAMES[m_min]}–{MONTH_NAMES[m_max]}" if m_min != m_max else MONTH_NAMES[m_min]
            highlight_label = f"{sel_year} (YTD: {span_txt})"
            prior_y = sel_year - 1
            if prior_y in available_years:
                b_start = period_bounds(prior_y, "Monthly", month=m_min)[0]
                b_end = period_bounds(prior_y, "Monthly", month=m_max)[1]
                base_slice = compute_period_slice(fact_df, b_start, b_end)
                comparison_title = f"{prior_y} (YTD: {span_txt}) → {sel_year} (YTD: {span_txt})"
                kpi_delta_caption = f"vs. matching {prior_y} ({span_txt})"
            else:
                comparison_title = f"{sel_year} (YTD: {span_txt}) — No prior year"
                kpi_delta_caption = "No prior year"
        else:
            c_start = fact_df[fact_df["year"] == sel_year]["pickup_date"].min()
            c_end = fact_df[fact_df["year"] == sel_year]["pickup_date"].max()
            highlight_label = str(sel_year)
            comparison_title = f"{sel_year} (No prior year)"

        cur_slice = compute_period_slice(fact_df, c_start, c_end)
        comp_cur, comp_base = cur_slice, base_slice
        highlight_range = (c_start, c_end)

    elif time_view == "Quarterly":
        timeline_grain = "Quarterly"
        if complete_quarters_df.empty:
            no_complete_period_msg = (
                "No complete 3-month quarters exist under **Simulate Pilot Gap** "
                "(only `2024-12`, `2025-01`, and `2026-01` are present). Switch to **Monthly**, **All Time**, or disable the Pilot Gap toggle."
            )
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
                comp_mode = st.segmented_control(
                    "Compare vs.",
                    options=["YoY", "QoQ"],
                    default="YoY",
                    format_func=lambda x: "Same Quarter Last Year (YoY)" if x == "YoY" else "Previous Quarter (QoQ)",
                    selection_mode="single",
                    key="q_comp",
                ) or "YoY"

            c_start, c_end = period_bounds(sel_year, "Quarterly", quarter=sel_q)
            cur_slice = compute_period_slice(fact_df, c_start, c_end)
            highlight_range = (c_start, c_end)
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
                b_start, b_end = period_bounds(by, "Quarterly", quarter=bq)
                base_slice = compute_period_slice(fact_df, b_start, b_end)
                comparison_title = f"{by}-Q{bq} → {sel_year}-Q{sel_q} ({tag})"
                kpi_delta_caption = f"vs. {by}-Q{bq} ({tag})"
            else:
                comparison_title = f"{sel_year}-Q{sel_q} (No {tag} baseline)"
                kpi_delta_caption = f"No {tag} baseline"

            comp_cur, comp_base = cur_slice, base_slice

    else:  # Monthly
        timeline_grain = "Monthly"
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
            comp_mode = st.segmented_control(
                "Compare vs.",
                options=["YoY", "MoM"],
                default="YoY",
                format_func=lambda x: "Same Month Last Year (YoY)" if x == "YoY" else "Previous Month (MoM)",
                selection_mode="single",
                key="m_comp",
            ) or "YoY"

        c_start, c_end = period_bounds(sel_year, "Monthly", month=sel_m)
        cur_slice = compute_period_slice(fact_df, c_start, c_end)
        highlight_range = (c_start, c_end)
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
            b_start, b_end = period_bounds(by, "Monthly", month=bm)
            base_slice = compute_period_slice(fact_df, b_start, b_end)
            comparison_title = f"{by}-{bm:02d} → {sel_year}-{sel_m:02d} ({tag})"
            kpi_delta_caption = f"vs. {by}-{bm:02d} ({tag})"
        else:
            comparison_title = f"{sel_year}-{sel_m:02d} (No {tag} baseline)"
            kpi_delta_caption = f"No {tag} baseline"

        comp_cur, comp_base = cur_slice, base_slice


# Guard when Quarterly is chosen during Pilot Gap simulation
if no_complete_period_msg:
    st.warning(no_complete_period_msg)
    st.stop()

assert cur_slice is not None

# ---------------------------------------------------------------------------
# Context Banner
# ---------------------------------------------------------------------------
if not cur_slice["is_complete"]:
    missing_cnt = len(cur_slice["missing_months"])
    comp_badge = f'<span class="badge badge-gap">Incomplete • {missing_cnt} missing mo</span>'
elif time_view == "Yearly" and cur_slice["expected_months"] < 12:
    comp_badge = '<span class="badge badge-ytd">Partial YTD (Matched Baseline)</span>'
else:
    comp_badge = '<span class="badge badge-complete">Complete</span>'

base_range_html = (
    f"<strong>Baseline:</strong> {comp_base['start'].strftime('%Y-%m-%d')} → {comp_base['end'].strftime('%Y-%m-%d')}"
    if comp_base is not None
    else "<strong>Baseline:</strong> None available"
)
focus_html = (
    f" &nbsp;•&nbsp; <strong>Highlighted:</strong> {SERVICE_META[focused_code]['service_name']} "
    f"(100% denominator preserved)"
    if focused_code
    else ""
)

st.markdown(
    f"""
    <div class="context-banner">
      <div>
        <strong>Active:</strong> {cur_slice['start'].strftime('%Y-%m-%d')} → {cur_slice['end'].strftime('%Y-%m-%d')}
        &nbsp;•&nbsp; {base_range_html}
        {focus_html}
      </div>
      <div>
        {comp_badge}
        <span class="badge badge-mock">MOCK DATA PROTOTYPE</span>
      </div>
    </div>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Compute Comparison Table & ALL Market Totals
# ---------------------------------------------------------------------------
comp_df, all_row = compute_comparison_metrics(comp_cur, comp_base)

# For All Time KPI cards, show cumulative trips + calendar span, with shift delta from comp_cur vs comp_base
kpi_trips = cur_slice["market_total"]
kpi_avg_daily = cur_slice["avg_daily_total"]
kpi_span_label = (
    f"{cur_slice['calendar_days']:,} days • {cur_slice['expected_months']} mo"
    if time_view == "All Time"
    else f"{cur_slice['calendar_days']:,} days"
)
if time_view == "All Time" and not cur_slice["is_complete"]:
    kpi_span_label = f"{cur_slice['observed_days']:,} / {cur_slice['calendar_days']:,} days"

# ---------------------------------------------------------------------------
# Row 1 — 4 Snapshot KPI Cards (ALL Market)
# ---------------------------------------------------------------------------
k1, k2, k3, k4 = st.columns(4)
with k1:
    st.metric(
        label="Recorded Trips (ALL)",
        value=fmt_compact(kpi_trips),
        delta=(
            f"{fmt_pct(all_row['Trip Growth %'])} ({kpi_delta_caption})"
            if not pd.isna(all_row["Trip Growth %"]) and time_view != "All Time"
            else (f"{cur_slice['observed_months']} observed mo" if time_view == "All Time" else "N/A")
        ),
        delta_color="normal" if not pd.isna(all_row["Trip Growth %"]) and time_view != "All Time" else "off",
    )
with k2:
    st.metric(
        label="Avg Daily Trips (ALL)",
        value=fmt_compact(kpi_avg_daily),
        delta=(
            f"{fmt_pct(all_row['Daily Growth %'])} {kpi_delta_caption}"
            if not pd.isna(all_row["Daily Growth %"])
            else "N/A"
        ),
        delta_color="normal" if not pd.isna(all_row["Daily Growth %"]) else "off",
    )
with k3:
    net_val = all_row["Net Trips"]
    st.metric(
        label=f"Net Trip Change ({comparison_title.split('(')[0].strip()})" if time_view == "All Time" else "Net Trip Change",
        value=fmt_compact(net_val, signed=True) if not pd.isna(net_val) else "N/A",
        delta=(
            f"{fmt_pct(all_row['Trip Growth %'])} {kpi_delta_caption}"
            if not pd.isna(all_row["Trip Growth %"])
            else "N/A"
        ),
        delta_color="normal" if not pd.isna(net_val) else "off",
    )
with k4:
    st.metric(
        label="Active Calendar Span",
        value=kpi_span_label,
        delta=(
            f"{cur_slice['observed_months']}/{cur_slice['expected_months']} months present"
            if not cur_slice["is_complete"]
            else "100% days covered"
        ),
        delta_color="inverse" if not cur_slice["is_complete"] else "off",
    )

if time_view == "All Time" and kpi_delta_caption:
    st.markdown(f'<div class="kpi-note">ℹ️ Cumulative totals span all observed dates; deltas, Waterfall, and Table shifts reflect <strong>{comparison_title}</strong>.</div>', unsafe_allow_html=True)

st.markdown("---")


# ---------------------------------------------------------------------------
# Row 2 — Timeline Visuals (Always Full History at Selected Grain)
# ---------------------------------------------------------------------------
tl_df = build_full_timeline(fact_df, timeline_grain)
t_left, t_right = st.columns(2)

with t_left:
    st.markdown("#### Historical Trend Line")
    line_metric = st.segmented_control(
        "Trend Metric",
        options=["Avg Daily Trips", "Total Trips", "Daily Index (Base = 100)"],
        default="Avg Daily Trips",
        selection_mode="single",
        key="line_metric",
        label_visibility="collapsed",
    ) or "Avg Daily Trips"

    metric_col_map = {
        "Avg Daily Trips": ("avg_daily_trips", "Trips / Day", ",.0f"),
        "Total Trips": ("recorded_trips", "Total Trips", ",.0f"),
        "Daily Index (Base = 100)": ("daily_index", "Index (Base = 100)", ".1f"),
    }
    y_col, y_title, y_fmt = metric_col_map[line_metric]

    fig_line = go.Figure()
    for code in SERVICE_CODES:
        meta = SERVICE_META[code]
        sdf = tl_df[tl_df["service_code"] == code].sort_values("period_start")
        is_dimmed = focused_code is not None and code != focused_code
        line_alpha = 0.22 if is_dimmed else 1.0
        line_width = 1.6 if is_dimmed else (3.3 if focused_code == code else 2.4)

        fig_line.add_trace(
            go.Scatter(
                x=sdf["period_label"],
                y=sdf[y_col],
                name=meta["short_label"],
                mode="lines+markers" if simulate_pilot_gap or timeline_grain == "Yearly" else "lines",
                connectgaps=False,  # Break lines cleanly on missing periods
                line={"color": hex_to_rgba(meta["color"], line_alpha), "width": line_width},
                marker={"size": 7 if not is_dimmed else 4, "color": hex_to_rgba(meta["color"], line_alpha)},
                hovertemplate=(
                    f"<b>{meta['service_name']}</b><br>"
                    f"Period: %{{x}}<br>"
                    f"{y_title}: %{{y:{y_fmt}}}<extra></extra>"
                ),
            )
        )

    # Subtle shaded highlight band on the selected period (Yearly / Quarterly / Monthly)
    if highlight_range is not None:
        h_start, h_end = highlight_range
        active_labels = (
            tl_df[(tl_df["period_start"] >= h_start) & (tl_df["period_start"] <= h_end)]["period_label"]
            .unique()
            .tolist()
        )
        if active_labels:
            x0_idx = tl_df["period_label"].unique().tolist().index(active_labels[0])
            x1_idx = tl_df["period_label"].unique().tolist().index(active_labels[-1])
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

    if line_metric == "Daily Index (Base = 100)":
        fig_line.add_hline(y=100, line_dash="dot", line_color="rgba(100,116,139,0.5)", line_width=1)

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
        yaxis={"gridcolor": "rgba(148,163,184,0.22)"},
    )
    st.plotly_chart(fig_line, width="stretch")

with t_right:
    st.markdown("#### Market Share Stacked Columns")
    bar_mode = st.segmented_control(
        "Share Mode",
        options=["100% Market Share", "Trip Volume"],
        default="100% Market Share",
        selection_mode="single",
        key="bar_mode",
        label_visibility="collapsed",
    ) or "100% Market Share"

    y_col_bar = "share_pct" if bar_mode == "100% Market Share" else "recorded_trips"
    y_title_bar = "Share (%)" if bar_mode == "100% Market Share" else "Recorded Trips"

    active_bar_labels: set[str] = set()
    if highlight_range is not None:
        h_start, h_end = highlight_range
        active_bar_labels = set(
            tl_df[(tl_df["period_start"] >= h_start) & (tl_df["period_start"] <= h_end)]["period_label"].tolist()
        )

    fig_bar = go.Figure()
    for code in SERVICE_CODES:
        meta = SERVICE_META[code]
        sdf = tl_df[tl_df["service_code"] == code].sort_values("period_start")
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
# Row 3 — Comparison Visuals (Growth Waterfall + Service Performance Table)
# ---------------------------------------------------------------------------
c_left, c_right = st.columns([1.05, 1.35])

with c_left:
    st.markdown("#### Growth Waterfall")
    wf_focus_note = (
        f" • Highlighting <strong>{SERVICE_META[focused_code]['short_label']}</strong> (totals unchanged)"
        if focused_code
        else ""
    )
    st.markdown(f'<div class="section-caption">{comparison_title}{wf_focus_note}</div>', unsafe_allow_html=True)

    if comp_base is None or comp_base["market_total"] <= 0:
        st.info("No prior baseline period exists for this selection, so growth decomposition is `N/A`.")
    else:
        prior_label = (
            f"Prior ({comp_base['start'].strftime('%b %y')}–{comp_base['end'].strftime('%b %y')})"
            if time_view == "Yearly" and comp_base["expected_months"] < 12
            else "Prior Total (ALL)"
        )
        wf_labels = [prior_label] + [SERVICE_META[c]["short_label"] for c in SERVICE_CODES] + ["Current Total (ALL)"]

        # Build per-bar waterfall geometry so Service Focus can highlight a single bar
        # while keeping the full ALL bridge intact (go.Waterfall only supports 1 color per type).
        wf_bases: list[float] = [0.0]
        wf_heights: list[float] = [comp_base["market_total"]]
        wf_end_levels: list[float] = [comp_base["market_total"]]
        wf_text: list[str] = [fmt_compact(comp_base["market_total"])]
        wf_text_colors: list[str] = ["rgba(100,116,139,0.75)" if focused_code else "#334155"]
        wf_fill_colors: list[str] = [hex_to_rgba("#334155", 0.35 if focused_code else 0.92)]
        wf_line_colors: list[str] = ["rgba(51,65,85,0.25)" if focused_code else "rgba(51,65,85,0.95)"]
        wf_line_widths: list[float] = [0.0]
        wf_hover: list[str] = [
            f"<b>{prior_label}</b><br>Recorded Trips: {fmt_int(comp_base['market_total'])}"
        ]

        running = comp_base["market_total"]
        all_levels = [comp_base["market_total"]]
        for r in comp_df.to_dict("records"):
            code = r["service_code"]
            delta = float(r["Net Trips"])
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
                SERVICE_META[code]["color"]
                if is_focused_bar
                else ("rgba(100,116,139,0.40)" if is_dimmed_bar else dir_hex)
            )
            wf_fill_colors.append(
                hex_to_rgba(dir_hex, 0.18 if is_dimmed_bar else (1.0 if is_focused_bar else 0.90))
            )
            wf_line_colors.append(SERVICE_META[code]["color"] if is_focused_bar else "rgba(0,0,0,0)")
            wf_line_widths.append(2.5 if is_focused_bar else 0.0)
            wf_hover.append(
                f"<b>{r['Service']}</b><br>"
                f"Net Trips: {fmt_compact(delta, signed=True)} ({fmt_int(delta)})<br>"
                f"Contribution to Market Growth: {fmt_pct(r['Contribution (pp)'], suffix=' pp')}"
            )

        all_levels.append(comp_cur["market_total"])
        wf_bases.append(0.0)
        wf_heights.append(comp_cur["market_total"])
        wf_end_levels.append(comp_cur["market_total"])
        wf_text.append(fmt_compact(comp_cur["market_total"]))
        wf_text_colors.append("rgba(100,116,139,0.75)" if focused_code else "#334155")
        wf_fill_colors.append(hex_to_rgba("#334155", 0.35 if focused_code else 0.92))
        wf_line_colors.append("rgba(51,65,85,0.25)" if focused_code else "rgba(51,65,85,0.95)")
        wf_line_widths.append(0.0)
        wf_hover.append(
            f"<b>Current Total (ALL)</b><br>"
            f"Recorded Trips: {fmt_int(comp_cur['market_total'])}<br>"
            f"ALL Net Change: {fmt_compact(all_row['Net Trips'], signed=True)} ({fmt_pct(all_row['Trip Growth %'])})"
        )

        # Connector lines between consecutive waterfall bars
        connectors = []
        for idx in range(len(wf_labels) - 1):
            connectors.append(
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
            )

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
        f" • Highlighting <strong>{SERVICE_META[focused_code]['short_label']}</strong> (all 4 rows kept for 100% denominator)"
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
                "Service": df_rows["Service"],
                "Group": df_rows["Group"],
                "Recorded Trips": df_rows["Recorded Trips"].map(fmt_compact),
                "Avg Trips/Day": df_rows["Avg Trips/Day"].map(fmt_compact),
                "Trip Growth %": df_rows["Trip Growth %"].map(lambda v: fmt_pct(v)),
                "Daily Growth %": df_rows["Daily Growth %"].map(lambda v: fmt_pct(v)),
                "Market Share %": df_rows["Market Share %"].map(lambda v: fmt_pct(v, signed=False)),
                "Share Change (pp)": df_rows["Share Change (pp)"].map(lambda v: fmt_pct(v, suffix=" pp")),
            }
        )

    perf_display = format_perf_table(comp_df)
    if focused_code is not None:
        svc_codes_order = comp_df["service_code"].tolist()
        highlight_bg = hex_to_rgba(SERVICE_META[focused_code]["color"], 0.18)

        def style_focus_row(row: pd.Series) -> list[str]:
            if svc_codes_order[row.name] == focused_code:
                return [f"background-color: {highlight_bg}; font-weight: 700;"] * len(row)
            return ["color: rgba(148, 163, 184, 0.55);"] * len(row)

        perf_display_obj = perf_display.reset_index(drop=True).style.apply(style_focus_row, axis=1)
    else:
        perf_display_obj = perf_display

    st.dataframe(
        perf_display_obj,
        hide_index=True,
        width="stretch",
    )

    st.caption("**ALL Total Market Row** *(computed synthetically at query time — never stored in fact table)*")
    st.dataframe(
        format_perf_table(pd.DataFrame([all_row])),
        hide_index=True,
        width="stretch",
    )


# ---------------------------------------------------------------------------
# Row 4 — Collapsible Reconciliation & Math Check Expander
# ---------------------------------------------------------------------------
with st.expander("🔍 Reconciliation & Math Check", expanded=False):
    sum_shares = float(comp_df["Market Share %"].sum())
    share_ok = abs(sum_shares - 100.0) < 1e-6

    checks = [
        {
            "Check": "Sum of Shares == 100.00%",
            "Left Side": f"{sum_shares:.6f}%",
            "Target (ALL)": "100.000000%",
            "Status": "PASS" if share_ok else "FAIL",
        }
    ]

    if comp_base is not None and comp_base["market_total"] > 0:
        sum_net = float(comp_df["Net Trips"].sum())
        all_net = float(all_row["Net Trips"])
        sum_share_chg = float(comp_df["Share Change (pp)"].sum())
        sum_contrib = float(comp_df["Contribution (pp)"].sum())
        all_growth = float(all_row["Trip Growth %"])

        checks.extend(
            [
                {
                    "Check": "Sum of Net Trips == ALL Net Trips",
                    "Left Side": f"{sum_net:,.0f}",
                    "Target (ALL)": f"{all_net:,.0f}",
                    "Status": "PASS" if abs(sum_net - all_net) < 1e-3 else "FAIL",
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
                "Target (ALL)": "No baseline period",
                "Status": "SKIP",
            }
        )

    st.dataframe(pd.DataFrame(checks), hide_index=True, width="stretch")
    st.caption(
        f"Active window: `{comp_cur['start'].date()}` to `{comp_cur['end'].date()}` "
        f"(`calendar_days={comp_cur['calendar_days']}`, `observed_days={comp_cur['observed_days']}`, "
        f"`is_complete={comp_cur['is_complete']}`)"
    )
