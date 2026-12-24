"""
Standalone Sandbox Prototype — Page 3: NYC Temporal Landscape (MOCK DATA).

Decluttered layout: single compact control row + Options popover, 4 KPI cards,
70/30 Hero 7x24 Heatmap + Slim Slot Inspector, full-width unified 4-service
hourly profile overlay, and 3 full-width tabs (Anomaly Calendar, Seasonality,
Math & DST Checks).

Completely isolated inside sandbox/: does NOT touch Bronze, Silver, Gold,
Airflow, PostgreSQL, Page 1, Page 2, or project_journal.md.

Run locally:
    streamlit run sandbox/mock_page3_temporal_landscape.py --server.port 8503
"""

from __future__ import annotations

import calendar
import datetime as dt

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st


st.set_page_config(
    page_title="NYC Temporal Landscape (Mock Prototype)",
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
# Constants: Services, Calendar, DST, Holidays & Curated Geo Scope
# ---------------------------------------------------------------------------
ALL_SERVICES = ["HVFHV", "YELLOW", "FHV", "GREEN"]
SERVICE_META = {
    "HVFHV": {"name": "HVFHV", "full": "High-Volume FHV (Uber/Lyft)", "color": "#3B82F6"},
    "YELLOW": {"name": "Yellow Taxi", "full": "Yellow Taxi", "color": "#F59E0B"},
    "FHV": {"name": "Standard FHV", "full": "Standard FHV", "color": "#8B5CF6"},
    "GREEN": {"name": "Green Taxi", "full": "Green Taxi", "color": "#10B981"},
}
SERVICE_FILTER_MAP = {
    "All 4 Services": ALL_SERVICES,
    "Excl. Standard FHV": ["HVFHV", "YELLOW", "GREEN"],
    "HVFHV": ["HVFHV"],
    "Yellow Taxi": ["YELLOW"],
    "Standard FHV": ["FHV"],
    "Green Taxi": ["GREEN"],
}

WEEKDAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
WEEKDAY_SHORT = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
MONTH_NAMES = {
    1: "Jan", 2: "Feb", 3: "Mar", 4: "Apr", 5: "May", 6: "Jun",
    7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec",
}
YEAR_COLORS = {
    2023: "#94A3B8",
    2024: "#3B82F6",
    2025: "#0F766E",
    2026: "#EA580C",
}

SPRING_FORWARD_DATES = {
    dt.date(2023, 3, 12),
    dt.date(2024, 3, 10),
    dt.date(2025, 3, 9),
    dt.date(2026, 3, 8),
}
FALL_BACK_DATES = {
    dt.date(2023, 11, 5),
    dt.date(2024, 11, 3),
    dt.date(2025, 11, 2),
}

HOLIDAY_LABELS = {
    dt.date(2023, 1, 1): "New Year's Day",
    dt.date(2024, 1, 1): "New Year's Day",
    dt.date(2025, 1, 1): "New Year's Day",
    dt.date(2026, 1, 1): "New Year's Day",
    dt.date(2023, 7, 4): "Independence Day",
    dt.date(2024, 7, 4): "Independence Day",
    dt.date(2025, 7, 4): "Independence Day",
    dt.date(2026, 7, 4): "Independence Day",
    dt.date(2023, 11, 23): "Thanksgiving",
    dt.date(2024, 11, 28): "Thanksgiving",
    dt.date(2025, 11, 27): "Thanksgiving",
    dt.date(2023, 12, 25): "Christmas Day",
    dt.date(2024, 12, 25): "Christmas Day",
    dt.date(2025, 12, 25): "Christmas Day",
}

SIMULATED_EVENTS = {
    dt.date(2023, 2, 14): ("Snow Advisory", 0.72),
    dt.date(2023, 9, 29): ("Flood Storm", 0.66),
    dt.date(2023, 12, 15): ("Holiday Surge", 1.24),
    dt.date(2024, 1, 16): ("Winter Storm", 0.70),
    dt.date(2024, 5, 18): ("Citywide Event", 1.22),
    dt.date(2024, 10, 12): ("Fall Peak Concert", 1.21),
    dt.date(2025, 1, 20): ("Freeze / Storm", 0.71),
    dt.date(2025, 6, 14): ("Summer Festival", 1.23),
    dt.date(2025, 10, 31): ("Halloween Friday", 1.27),
    dt.date(2026, 2, 9): ("Blizzard Watch", 0.67),
    dt.date(2026, 6, 21): ("World Event Weekend", 1.25),
    dt.date(2026, 10, 17): ("Autumn Peak Event", 1.22),
}

NYC_BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]

# Mapped NYC pickup coverage weights (demonstrates FHV ~21% pickup coverage drop)
MAPPED_NYC_COV = {"HVFHV": 0.999, "YELLOW": 0.995, "FHV": 0.210, "GREEN": 0.997}

BOROUGH_SCALE = {
    "Manhattan":     {"HVFHV": 0.420, "YELLOW": 0.800, "FHV": 0.045, "GREEN": 0.290},
    "Brooklyn":      {"HVFHV": 0.255, "YELLOW": 0.055, "FHV": 0.040, "GREEN": 0.255},
    "Queens":        {"HVFHV": 0.195, "YELLOW": 0.130, "FHV": 0.040, "GREEN": 0.375},
    "Bronx":         {"HVFHV": 0.105, "YELLOW": 0.009, "FHV": 0.030, "GREEN": 0.075},
    "Staten Island": {"HVFHV": 0.024, "YELLOW": 0.001, "FHV": 0.055, "GREEN": 0.002},
}

CURATED_ZONES = [
    {"id": 161, "name": "Midtown Center", "borough": "Manhattan", "share": {"HVFHV": 0.068, "YELLOW": 0.115, "FHV": 0.080, "GREEN": 0.015}},
    {"id": 237, "name": "Upper East Side South", "borough": "Manhattan", "share": {"HVFHV": 0.055, "YELLOW": 0.110, "FHV": 0.070, "GREEN": 0.020}},
    {"id": 68,  "name": "East Chelsea", "borough": "Manhattan", "share": {"HVFHV": 0.052, "YELLOW": 0.070, "FHV": 0.050, "GREEN": 0.015}},
    {"id": 79,  "name": "East Village", "borough": "Manhattan", "share": {"HVFHV": 0.060, "YELLOW": 0.065, "FHV": 0.055, "GREEN": 0.015}},
    {"id": 42,  "name": "Central Harlem North", "borough": "Manhattan", "share": {"HVFHV": 0.032, "YELLOW": 0.018, "FHV": 0.045, "GREEN": 0.220}},
    {"id": 132, "name": "JFK Airport", "borough": "Queens", "share": {"HVFHV": 0.110, "YELLOW": 0.360, "FHV": 0.120, "GREEN": 0.025}},
    {"id": 138, "name": "LaGuardia Airport", "borough": "Queens", "share": {"HVFHV": 0.095, "YELLOW": 0.280, "FHV": 0.095, "GREEN": 0.020}},
    {"id": 7,   "name": "Astoria", "borough": "Queens", "share": {"HVFHV": 0.058, "YELLOW": 0.025, "FHV": 0.075, "GREEN": 0.120}},
    {"id": 255, "name": "Williamsburg (North)", "borough": "Brooklyn", "share": {"HVFHV": 0.072, "YELLOW": 0.085, "FHV": 0.060, "GREEN": 0.090}},
    {"id": 65,  "name": "Downtown Brooklyn", "borough": "Brooklyn", "share": {"HVFHV": 0.058, "YELLOW": 0.060, "FHV": 0.065, "GREEN": 0.085}},
    {"id": 168, "name": "Mott Haven / Port Morris", "borough": "Bronx", "share": {"HVFHV": 0.078, "YELLOW": 0.090, "FHV": 0.090, "GREEN": 0.110}},
    {"id": 221, "name": "Stapleton", "borough": "Staten Island", "share": {"HVFHV": 0.130, "YELLOW": 0.120, "FHV": 0.380, "GREEN": 0.150}},
]


# ---------------------------------------------------------------------------
# Formatting & Geo Scaling Helpers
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


def get_geo_multipliers(
    geo_scope: str,
    sel_borough: str | None,
    sel_zone: dict | None,
) -> dict[str, float]:
    if geo_scope == "All Recorded Pickups":
        return {sc: 1.0 for sc in ALL_SERVICES}
    if geo_scope == "Mapped NYC Only":
        return dict(MAPPED_NYC_COV)
    if geo_scope == "Borough" and sel_borough is not None:
        return dict(BOROUGH_SCALE[sel_borough])
    if geo_scope == "Taxi Zone" and sel_zone is not None:
        b = sel_zone["borough"]
        return {sc: BOROUGH_SCALE[b][sc] * sel_zone["share"][sc] for sc in ALL_SERVICES}
    return {sc: 1.0 for sc in ALL_SERVICES}


# ---------------------------------------------------------------------------
# Fast & Realistic Mock Hourly Generator (Option A Architecture)
# ---------------------------------------------------------------------------
def _build_hourly_curves() -> dict[str, dict[str, np.ndarray]]:
    h = np.arange(24, dtype=float)

    def norm(arr: np.ndarray) -> np.ndarray:
        arr = np.maximum(arr, 0.05)
        return arr / arr.sum()

    def g(center: float, width: float, height: float) -> np.ndarray:
        d = np.minimum(np.abs(h - center), 24.0 - np.abs(h - center))
        return height * np.exp(-0.5 * (d / width) ** 2)

    return {
        "HVFHV": {
            "WEEKDAY": norm(0.55 + g(8, 1.8, 2.35) + g(13, 2.6, 1.15) + g(18, 2.1, 3.05) + g(22.5, 2.0, 1.35)),
            "WEEKEND": norm(0.75 + g(1, 1.9, 1.85) + g(12, 2.4, 1.75) + g(18, 2.4, 2.80) + g(22.5, 2.0, 1.95)),
        },
        "YELLOW": {
            "WEEKDAY": norm(0.32 + g(8.5, 1.8, 1.65) + g(13.5, 2.8, 1.85) + g(18, 1.8, 3.45) + g(21.5, 1.9, 1.20)),
            "WEEKEND": norm(0.45 + g(1, 1.8, 1.15) + g(13, 2.4, 1.95) + g(16, 2.1, 2.90) + g(21.5, 2.1, 1.35)),
        },
        "FHV": {
            "WEEKDAY": norm(0.35 + g(9, 2.1, 3.10) + g(14.5, 2.9, 1.45) + g(18, 2.2, 1.50)),
            "WEEKEND": norm(0.42 + g(10, 2.3, 2.75) + g(15, 2.6, 1.55) + g(20, 2.3, 1.05)),
        },
        "GREEN": {
            "WEEKDAY": norm(0.28 + g(9, 2.0, 1.40) + g(13.5, 2.6, 1.55) + g(17, 2.0, 3.10)),
            "WEEKEND": norm(0.32 + g(11, 2.2, 1.55) + g(15, 2.2, 2.95) + g(19.5, 2.2, 1.15)),
        },
    }


@st.cache_data
def generate_mock_hourly_data(seed: int = 42) -> tuple[pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    dates = pd.date_range("2023-01-01", "2026-10-31", freq="D")
    curves = _build_hourly_curves()

    base_daily = {"HVFHV": 650_000.0, "YELLOW": 108_000.0, "FHV": 60_500.0, "GREEN": 1_850.0}
    yoy_growth = {"HVFHV": 0.042, "YELLOW": 0.036, "FHV": 0.032, "GREEN": -0.045}
    month_season = {
        1: 0.87, 2: 0.91, 3: 0.99, 4: 1.01, 5: 1.04, 6: 1.02,
        7: 0.96, 8: 0.93, 9: 1.03, 10: 1.08, 11: 1.09, 12: 1.13,
    }
    dow_mult = {1: 0.94, 2: 0.97, 3: 1.00, 4: 1.05, 5: 1.11, 6: 1.07, 7: 0.88}

    hours_full = np.arange(24, dtype=np.int16)
    all_chunks = []
    meta_rows = []

    for ts in dates:
        d = ts.date()
        y, m = d.year, d.month
        iso_wd = d.isoweekday()
        day_type = "WEEKEND" if iso_wd >= 6 else "WEEKDAY"
        if d in SPRING_FORWARD_DATES:
            clock_day = "SPRING_FORWARD"
            hrs = hours_full[hours_full != 2]
        elif d in FALL_BACK_DATES:
            clock_day = "FALL_BACK"
            hrs = hours_full
        else:
            clock_day = "NORMAL"
            hrs = hours_full

        note = HOLIDAY_LABELS.get(d, "")
        event_mult = 1.0
        if d in HOLIDAY_LABELS:
            if m == 1 and d.day == 1:
                event_mult = 0.86
            elif m == 7 and d.day == 4:
                event_mult = 0.71
            elif m == 11:
                event_mult = 0.59
            elif m == 12:
                event_mult = 0.56
        elif d in SIMULATED_EVENTS and clock_day == "NORMAL":
            ev_name, ev_m = SIMULATED_EVENTS[d]
            note = ev_name
            event_mult = ev_m

        if clock_day == "SPRING_FORWARD":
            note = f"{note + ' • ' if note else ''}DST Spring Forward (no 02:00)"
        elif clock_day == "FALL_BACK":
            note = f"{note + ' • ' if note else ''}DST Fall Back (double 01:00)"

        meta_rows.append(
            {
                "pickup_date": d,
                "iso_weekday": iso_wd,
                "day_type": day_type,
                "clock_day": clock_day,
                "year": y,
                "month": m,
                "note": note,
            }
        )

        years_elapsed = (d - dt.date(2023, 1, 1)).days / 365.25
        for sc in ALL_SERVICES:
            daily_target = (
                base_daily[sc]
                * ((1.0 + yoy_growth[sc]) ** years_elapsed)
                * month_season[m]
                * dow_mult[iso_wd]
                * event_mult
                * float(rng.normal(1.0, 0.025))
            )
            profile = curves[sc][day_type].copy()

            if sc == "HVFHV" and iso_wd in (5, 6):
                profile[[22, 23, 0, 1, 2]] *= 1.32
                profile /= profile.sum()

            if m == 1 and d.day == 1:
                profile[0] *= 3.8
                profile[1] *= 6.0
                profile[2] *= 4.8
                profile[3] *= 2.8
                profile[11:18] *= 0.65

            if clock_day == "FALL_BACK":
                profile[1] *= 1.80

            noise = np.clip(rng.normal(1.0, 0.045, size=24), 0.78, 1.25)
            counts_24 = np.maximum(1, np.rint(daily_target * profile * noise)).astype(np.int64)
            counts = counts_24[hrs]

            n = len(hrs)
            all_chunks.append(
                pd.DataFrame(
                    {
                        "pickup_date": [d] * n,
                        "pickup_hour": hrs,
                        "service_code": [sc] * n,
                        "recorded_trips": counts,
                        "iso_weekday": np.full(n, iso_wd, dtype=np.int8),
                        "day_type": [day_type] * n,
                        "clock_day": [clock_day] * n,
                        "year": np.full(n, y, dtype=np.int16),
                        "month": np.full(n, m, dtype=np.int8),
                    }
                )
            )

    return pd.concat(all_chunks, ignore_index=True), pd.DataFrame(meta_rows)


# ---------------------------------------------------------------------------
# Baseline Anomaly Calculator (Preceding 8 Weeks, Same ISO Weekday, Normal Only)
# ---------------------------------------------------------------------------
def compute_daily_anomalies(daily_all: pd.DataFrame, date_meta: pd.DataFrame) -> pd.DataFrame:
    merged = date_meta.merge(daily_all[["pickup_date", "actual_trips"]], on="pickup_date", how="left")
    merged["actual_trips"] = merged["actual_trips"].fillna(0).astype(float)

    actual_map = dict(zip(merged["pickup_date"], merged["actual_trips"]))
    clock_map = dict(zip(merged["pickup_date"], merged["clock_day"]))
    min_date = dt.date(2023, 1, 1)

    baselines, ref_counts, devs, diffs, statuses = [], [], [], [], []
    for r in merged.itertuples(index=False):
        d = r.pickup_date
        if r.clock_day != "NORMAL":
            baselines.append(np.nan)
            ref_counts.append(0)
            devs.append(np.nan)
            diffs.append(np.nan)
            statuses.append("DST Transition")
            continue

        refs = []
        for w in range(1, 9):
            ref_d = d - dt.timedelta(days=7 * w)
            if ref_d < min_date:
                continue
            if clock_map.get(ref_d) == "NORMAL":
                refs.append(actual_map[ref_d])

        rc = len(refs)
        ref_counts.append(rc)
        if rc < 4:
            baselines.append(np.nan)
            devs.append(np.nan)
            diffs.append(np.nan)
            statuses.append("Unavailable")
            continue

        b_med = float(np.median(refs))
        act = float(r.actual_trips)
        diff = act - b_med
        dev = (100.0 * diff / b_med) if b_med > 0 else np.nan
        baselines.append(b_med)
        diffs.append(diff)
        devs.append(dev)
        statuses.append("Scored" if pd.notna(dev) else "Unavailable")

    merged["baseline_median"] = baselines
    merged["ref_count"] = ref_counts
    merged["trip_diff"] = diffs
    merged["deviation_pct"] = devs
    merged["status"] = statuses
    return merged


# ---------------------------------------------------------------------------
# Load Data & Initialize Session State Cleanly
# ---------------------------------------------------------------------------
hourly_raw, date_meta = generate_mock_hourly_data(seed=42)
avail_years = sorted(date_meta["year"].unique().tolist())
avail_ym = sorted({(int(r.year), int(r.month)) for r in date_meta.itertuples(index=False)})
avail_ym_set = set(avail_ym)
full_years = [y for y in avail_years if all((y, m) in avail_ym_set for m in range(1, 13))]

q_recs = []
for y in avail_years:
    for q in (1, 2, 3, 4):
        if all((y, q * 3 - 2 + off) in avail_ym_set for off in (0, 1, 2)):
            q_recs.append({"year": y, "quarter": q})
complete_quarters_df = pd.DataFrame(q_recs)

if "p3_time_view" not in st.session_state:
    st.session_state["p3_time_view"] = "Monthly"
if "p3_m_year" not in st.session_state:
    st.session_state["p3_m_year"] = 2026
if "p3_m_num" not in st.session_state:
    st.session_state["p3_m_num"] = 10
if "p3_stat_mode" not in st.session_state:
    st.session_state["p3_stat_mode"] = "Median"


def _load_jan_2024_preset() -> None:
    st.session_state["p3_time_view"] = "Monthly"
    st.session_state["p3_m_year"] = 2024
    st.session_state["p3_m_num"] = 1
    st.session_state["p3_insp_wd"] = "Monday"
    st.session_state["p3_insp_hr"] = 1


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
            key="p3_time_view",
        )
        or "Monthly"
    )

with c_per:
    if time_view == "All Time":
        win_start, win_end = dt.date(2023, 1, 1), dt.date(2026, 10, 31)
        period_label = "All Time (2023-01 – 2026-10)"
        st.selectbox("Period", options=["Jan 2023 – Oct 2026"], index=0, disabled=True, key="p3_all_span")
    elif time_view == "Yearly":
        default_y = full_years[-1] if full_years else avail_years[-1]
        sel_y = st.selectbox("Year", options=avail_years, index=avail_years.index(default_y), key="p3_y_year")
        y_months = sorted(m for y, m in avail_ym if y == sel_y)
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
            sel_y = st.selectbox("Year", options=q_years, index=len(q_years) - 1, key="p3_q_year")
        q_opts = sorted(complete_quarters_df[complete_quarters_df["year"] == sel_y]["quarter"].tolist())
        with qc2:
            sel_q = st.selectbox("Quarter", options=q_opts, index=len(q_opts) - 1, format_func=lambda q: f"Q{q}", key="p3_q_num")
        win_start, win_end = quarter_bounds(sel_y, sel_q)
        period_label = f"{sel_y}-Q{sel_q}"
    else:  # Monthly
        mc1, mc2 = st.columns(2)
        with mc1:
            sel_y = st.selectbox("Year", options=avail_years, key="p3_m_year")
        m_opts = sorted(m for y, m in avail_ym if y == sel_y)
        if st.session_state["p3_m_num"] not in m_opts:
            st.session_state["p3_m_num"] = m_opts[-1]
        with mc2:
            sel_m = st.selectbox("Month", options=m_opts, format_func=lambda m: MONTH_NAMES[m], key="p3_m_num")
        win_start, win_end = month_bounds(sel_y, sel_m)
        period_label = f"{MONTH_NAMES[sel_m]} {sel_y}"

with c_svc:
    svc_filter_label = st.selectbox(
        "Services",
        options=list(SERVICE_FILTER_MAP.keys()),
        index=0,
        key="p3_svc_filter",
    )
active_services = SERVICE_FILTER_MAP[svc_filter_label]

with c_geo:
    geo_scope = st.selectbox(
        "Geography",
        options=["All Recorded Pickups", "Mapped NYC Only", "Borough", "Taxi Zone"],
        index=0,
        key="p3_geo_scope",
    )

with c_opt:
    with st.popover("⚙️ Options", width="stretch"):
        st.segmented_control(
            "Statistic",
            options=["Median", "Mean"],
            selection_mode="single",
            key="p3_stat_mode",
        )
        st.divider()
        st.button(
            "Load Jan 2024 Preset (New Year's Spike Test)",
            on_click=_load_jan_2024_preset,
            width="stretch",
        )
        st.caption("Jumps to Jan 2024 & sets Slot Inspector to Monday 01:00.")

stat_mode = st.session_state.get("p3_stat_mode") or "Median"

# Secondary compact row ONLY when Borough or Taxi Zone is chosen
sel_borough: str | None = None
sel_zone: dict | None = None
if geo_scope in ("Borough", "Taxi Zone"):
    gc1, gc2, _ = st.columns([1.0, 1.3, 2.7])
    with gc1:
        sel_borough = st.selectbox("Borough", options=NYC_BOROUGHS, index=0, key="p3_geo_boro")
    if geo_scope == "Taxi Zone" and sel_borough is not None:
        with gc2:
            z_opts = [z for z in CURATED_ZONES if z["borough"] == sel_borough]
            z_labels = [f"{z['name']} ({z['id']})" for z in z_opts]
            sel_z_lbl = st.selectbox("Taxi Zone", options=z_labels, index=0, key="p3_geo_zone")
            sel_zone = z_opts[z_labels.index(sel_z_lbl)]

geo_label = geo_scope
if geo_scope == "Borough" and sel_borough:
    geo_label = sel_borough
elif geo_scope == "Taxi Zone" and sel_zone:
    geo_label = f"{sel_zone['name']} ({sel_zone['id']})"

# Scale mock hourly data once for active services + geography (exact integers)
mults = get_geo_multipliers(geo_scope, sel_borough, sel_zone)
scaled = hourly_raw[hourly_raw["service_code"].isin(active_services)].copy()
scaled["recorded_trips"] = np.rint(
    scaled["recorded_trips"].to_numpy(dtype=float) * scaled["service_code"].map(mults).to_numpy(dtype=float)
).astype(np.int64)

# Full-history daily totals (includes DST days — used for seasonality & 8-week anomaly baseline)
daily_all_full = (
    scaled.groupby("pickup_date", as_index=False)["recorded_trips"]
    .sum()
    .rename(columns={"recorded_trips": "actual_trips"})
)
anomaly_full = compute_daily_anomalies(daily_all_full, date_meta)

# Filter to selected date window
win_mask_meta = (date_meta["pickup_date"] >= win_start) & (date_meta["pickup_date"] <= win_end)
win_dst_dates = sorted(date_meta.loc[win_mask_meta & (date_meta["clock_day"] != "NORMAL"), "pickup_date"].tolist())
win_hourly_all = scaled[(scaled["pickup_date"] >= win_start) & (scaled["pickup_date"] <= win_end)].copy()

# Sum to ONE observation per (pickup_date, pickup_hour) BEFORE Median/Mean!
normal_win = win_hourly_all[win_hourly_all["clock_day"] == "NORMAL"]
obs_all = (
    normal_win.groupby(["pickup_date", "pickup_hour", "iso_weekday", "day_type"], as_index=False)["recorded_trips"]
    .sum()
)
daily_norm = obs_all.groupby(["pickup_date", "iso_weekday", "day_type"], as_index=False)["recorded_trips"].sum()

# Single muted status line
st.markdown(
    f'<div class="status-line">'
    f'Active: <b>{period_label}</b> · Statistic: <b>{stat_mode}</b> · Services: <b>{svc_filter_label}</b> · '
    f'Scope: <b>{geo_label}</b> · DST days excluded from 24h profiles: <b>{len(win_dst_dates)}</b> · MOCK DATA'
    f'</div>',
    unsafe_allow_html=True,
)

# Compact inline amber warning pill ONLY when narrowed geo AND FHV active
if geo_scope != "All Recorded Pickups" and "FHV" in active_services:
    fhv_cov_pct = 100.0 * MAPPED_NYC_COV["FHV"]
    si_note = " (higher in Staten Island)" if sel_borough == "Staten Island" else ""
    st.warning(
        f"Standard FHV mapped pickup coverage is ~{fhv_cov_pct:.0f}% citywide{si_note} — missing pickups are never imputed.",
        icon="⚠️",
    )


# ---------------------------------------------------------------------------
# Row 1 — 4 Clean Snapshot KPI Cards
# ---------------------------------------------------------------------------
def agg_stat(series: pd.Series) -> float:
    return float(series.median() if stat_mode == "Median" else series.mean())


hr_stats = obs_all.groupby("pickup_hour")["recorded_trips"].agg(
    stat_val=agg_stat, mean_val="mean", median_val="median", sample_days="count"
).reset_index()
dow_stats = daily_norm.groupby("iso_weekday")["recorded_trips"].agg(
    stat_val=agg_stat, sample_days="count"
).reset_index()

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
)
stat_key = "median_val" if stat_mode == "Median" else "mean_val"
cell_lookup = {(int(r.iso_weekday), int(r.pickup_hour)): r for r in cell_stats.itertuples(index=False)}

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
            trough_txt = f"{WEEKDAY_SHORT[int(trough.iso_weekday) - 1]} {int(trough.pickup_hour):02d}h ({fmt_compact(getattr(trough, stat_key))})"
            st.markdown(
                f'<div class="mini-summary"><b>Top 3:</b> {top3_txt}<br><b>Trough:</b> {trough_txt}</div>',
                unsafe_allow_html=True,
            )

        jan_in_win = any(d.month == 1 and d.day == 1 for d in date_meta.loc[win_mask_meta, "pickup_date"])
        hottest = cell_stats.loc[cell_stats[stat_key].idxmax()] if not cell_stats.empty else None
        if "p3_insp_wd" not in st.session_state:
            st.session_state["p3_insp_wd"] = (
                "Monday" if jan_in_win else (WEEKDAY_NAMES[int(hottest["iso_weekday"]) - 1] if hottest is not None else "Friday")
            )
        if "p3_insp_hr" not in st.session_state:
            st.session_state["p3_insp_hr"] = (
                1 if jan_in_win else (int(hottest["pickup_hour"]) if hottest is not None else 18)
            )

        ic1, ic2 = st.columns(2)
        with ic1:
            insp_wd_name = st.selectbox("Day", options=WEEKDAY_NAMES, key="p3_insp_wd")
        with ic2:
            insp_hr = st.selectbox("Hour", options=list(range(24)), format_func=lambda h: f"{h:02d}:00", key="p3_insp_hr")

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

            note_map = dict(zip(date_meta["pickup_date"], date_meta["note"]))
            insp_display = pd.DataFrame(
                {
                    "Date": insp_rows["pickup_date"].astype(str),
                    "Pickups": insp_rows["recorded_trips"].map(fmt_int),
                    "Note": insp_rows["pickup_date"].map(lambda d: note_map.get(d, "") or "—"),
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
            key="p3_prof_day",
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
            key="p3_prof_metric",
            label_visibility="collapsed",
        )
        or "Hourly Share %"
    )

prof_src = normal_win if prof_day_slice == "All Days" else (
    normal_win[normal_win["day_type"] == "WEEKDAY"]
    if prof_day_slice == "Weekdays"
    else normal_win[normal_win["day_type"] == "WEEKEND"]
)

fig_prof = go.Figure()
share_check_results = []
peak_notes = []

for sc in active_services:
    meta = SERVICE_META[sc]
    sub_all = prof_src[prof_src["service_code"] == sc]
    if sub_all.empty:
        continue

    if prof_metric == "Hourly Share %":
        # Share % sums normal-date counts per hour so 24 shares sum strictly to 100.0%
        hr_s = sub_all.groupby("pickup_hour")["recorded_trips"].sum().reindex(range(24), fill_value=0).astype(float)
        tot = float(hr_s.sum())
        y_vals = (100.0 * hr_s / tot) if tot > 0 else hr_s * 0.0
        share_check_results.append((sc, float(y_vals.sum())))
        pk_h = int(y_vals.idxmax())
        peak_notes.append(f"**{meta['name']}:** `{pk_h:02d}:00` ({float(y_vals.loc[pk_h]):.1f}%)")
        hover_t = f"<b>{meta['full']}</b> ({prof_day_slice})<br>Hour: %{{x:02d}}:00<br>Share: %{{y:.2f}}%<extra></extra>"
    else:
        hr_s = sub_all.groupby("pickup_hour")["recorded_trips"].agg(agg_stat).reindex(range(24), fill_value=0.0)
        y_vals = hr_s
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

with tab_cal:
    if time_view == "All Time":
        tc1, tc2 = st.columns([3.0, 0.9], vertical_alignment="bottom")
        with tc1:
            st.markdown('<div class="section-caption">Baseline = preceding 8 same-weekdays (normal days, min 4 refs) · <b>Gray</b> = Unavailable / DST Transition</div>', unsafe_allow_html=True)
        with tc2:
            cal_year = st.selectbox("Calendar Year", options=avail_years, index=avail_years.index(2025), key="p3_cal_year")
        cal_start, cal_end = dt.date(cal_year, 1, 1), min(dt.date(cal_year, 12, 31), dt.date(2026, 10, 31))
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
        ev = f"<br>Note: <i>{r.note}</i>" if r.note else ""
        if r.status == "DST Transition":
            return (
                f"<b>{r.pickup_date} ({WEEKDAY_SHORT[r.iso_weekday - 1]})</b><br>"
                f"Status: DST Transition (excluded from baseline/scoring)<br>"
                f"Actual Pickups: {fmt_int(r.actual_trips)}{ev}"
            )
        if r.status == "Unavailable":
            return (
                f"<b>{r.pickup_date} ({WEEKDAY_SHORT[r.iso_weekday - 1]})</b><br>"
                f"Status: Unavailable ({int(r.ref_count)}/8 prior refs, need ≥ 4)<br>"
                f"Actual Pickups: {fmt_int(r.actual_trips)}{ev}"
            )
        return (
            f"<b>{r.pickup_date} ({WEEKDAY_SHORT[r.iso_weekday - 1]})</b><br>"
            f"Actual Pickups: {fmt_int(r.actual_trips)}<br>"
            f"Baseline Median: {fmt_int(r.baseline_median)} ({int(r.ref_count)}/8 refs)<br>"
            f"Signed Diff: {int(round(r.trip_diff)):+,d}<br>"
            f"% Deviation: <b>{r.deviation_pct:+.2f}%</b>{ev}"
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
        '<div class="section-caption">Mean daily pickups per complete month (includes DST transition days) · Missing months (Nov–Dec 2026) left gapped</div>',
        unsafe_allow_html=True,
    )
    seas_df = anomaly_full.groupby(["year", "month"], as_index=False)["actual_trips"].mean()
    fig_seas = go.Figure()
    for y in avail_years:
        ysub = seas_df[seas_df["year"] == y].set_index("month")["actual_trips"].reindex(range(1, 13))
        fig_seas.add_trace(
            go.Scatter(
                x=list(range(1, 13)),
                y=ysub.to_numpy(dtype=float),
                mode="lines+markers",
                name=str(y),
                connectgaps=False,
                line={"color": YEAR_COLORS.get(y, "#475569"), "width": 2.6},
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
    # Compute share check strictly across active services regardless of Row 3 metric toggle
    share_verify = []
    for sc in active_services:
        sub_s = prof_src[prof_src["service_code"] == sc]
        if sub_s.empty:
            continue
        hr_sum = sub_s.groupby("pickup_hour")["recorded_trips"].sum().reindex(range(24), fill_value=0).astype(float)
        if hr_sum.sum() > 0:
            share_verify.append(float((100.0 * hr_sum / hr_sum.sum()).sum()))
    max_share_err = max((abs(s - 100.0) for s in share_verify), default=0.0)

    dst_in_daily = int(daily_all_full["pickup_date"].isin(win_dst_dates).sum())
    dst_in_hourly = int(obs_all["pickup_date"].isin(win_dst_dates).sum())
    dst_scored = int(
        anomaly_full[
            anomaly_full["pickup_date"].isin(win_dst_dates) & (anomaly_full["status"] == "Scored")
        ].shape[0]
    )

    chk_daily = daily_all_full[daily_all_full["pickup_date"].isin(daily_norm["pickup_date"])].set_index("pickup_date")["actual_trips"]
    chk_norm = daily_norm.set_index("pickup_date")["recorded_trips"]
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
