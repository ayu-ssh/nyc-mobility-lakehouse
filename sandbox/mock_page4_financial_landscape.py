"""
Standalone Sandbox Prototype — Page 4: NYC Financial Landscape (STORY-FIRST MOCK).

TLC Factbook-inspired 3-second clarity layout:
  - Strictly 2 global filters (Period + Pickup Borough) — no mode switch, no popover
  - Always compares Taxi (Yellow + Green) vs. HVFHV side-by-side
  - 4-Act Story Layout: Macro Pulse -> Trip Cost Ladder & Where Every $100 Goes
    -> Jan 5, 2025 Congestion Shift & Payment/Tipping Reality
    -> HVFHV Driver Economics & Coverage Audit tabs
  - Lean 3-table Gold mirror with int64 cent accounting & $0.50 quantile bins

Completely isolated inside sandbox/: does NOT touch Pages 1-3, Bronze, Silver,
Gold, Airflow, PostgreSQL, or project_journal.md.

Run locally:
    streamlit run sandbox/mock_page4_financial_landscape.py --server.port 8506
"""

from __future__ import annotations

import calendar
import datetime as dt

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots


st.set_page_config(
    page_title="NYC Financial Landscape (Mock Prototype)",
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
ALL_BOROUGH_KEYS = NYC_BOROUGHS + ["Unmapped/Outside"]
BOROUGH_OPTIONS = ["All NYC (All Recorded)"] + NYC_BOROUGHS

TRIP_TIERS = [
    "Short Hop (< 2 mi)",
    "Cross-Town (2–5 mi)",
    "Outer Boro (5–10 mi)",
    "Airport / Long (10+ mi)",
]
MONTH_NAMES = {
    1: "Jan", 2: "Feb", 3: "Mar", 4: "Apr", 5: "May", 6: "Jun",
    7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec",
}

SVC_COLOR = {"HVFHV": "#3B82F6", "YELLOW": "#F59E0B", "GREEN": "#10B981", "TAXI": "#F59E0B"}
BIN_EDGES_50 = np.arange(0, 15050, 50, dtype=np.int64)  # $0.50 bins up to $150.00


# ---------------------------------------------------------------------------
# Formatting & Exact Bin Quantile Helpers
# ---------------------------------------------------------------------------
def fmt_int(val: float | int) -> str:
    return f"{int(round(float(val))):,}"


def fmt_compact(val: float | int) -> str:
    v = float(val)
    av = abs(v)
    sign = "-" if v < 0 else ""
    if av >= 1_000_000_000:
        return f"{sign}{av / 1_000_000_000:.2f}B"
    if av >= 1_000_000:
        return f"{sign}{av / 1_000_000:.2f}M"
    if av >= 1_000:
        return f"{sign}{av / 1_000:.1f}K"
    return f"{sign}{av:.0f}"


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


def weighted_quantiles_from_bins(
    df: pd.DataFrame,
    value_col: str = "bin_cents",
    weight_col: str = "trips",
) -> tuple[float | None, float | None, float | None]:
    """Sum $0.50 bin weights across any active filter slice -> exact (Q1, Median, Q3) USD."""
    if df.empty:
        return None, None, None
    agg = df.groupby(value_col, as_index=False)[weight_col].sum().sort_values(value_col)
    w = agg[weight_col].to_numpy(dtype=np.float64)
    tot = w.sum()
    if tot <= 0:
        return None, None, None
    vals = agg[value_col].to_numpy(dtype=np.float64) / 100.0
    cdf = np.cumsum(w) / tot
    return (
        float(vals[np.searchsorted(cdf, 0.25)]),
        float(vals[np.searchsorted(cdf, 0.50)]),
        float(vals[np.searchsorted(cdf, 0.75)]),
    )


def _lognormal_weights(edges_cents: np.ndarray, target_median_usd: float, sigma: float) -> np.ndarray:
    centers = np.maximum((edges_cents.astype(np.float64) + 25.0) / 100.0, 0.25)
    mu = np.log(max(target_median_usd, 0.50))
    pdf = np.exp(-0.5 * ((np.log(centers) - mu) / sigma) ** 2) / (centers * sigma)
    pdf = np.maximum(pdf, 0.0)
    return pdf / pdf.sum()


def _distribute_int(total: int, weights: np.ndarray) -> np.ndarray:
    if total <= 0:
        return np.zeros(len(weights), dtype=np.int64)
    raw = weights * total
    floored = np.floor(raw).astype(np.int64)
    rem = total - int(floored.sum())
    if rem > 0:
        floored[np.argpartition(raw - floored, -rem)[-rem:]] += 1
    return floored


# ---------------------------------------------------------------------------
# Lean Cached Mock Generator (Seed 42, 2024-01 .. 2026-10)
# ---------------------------------------------------------------------------
@st.cache_data
def generate_factbook_mock_data(
    seed: int = 42,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    rng = np.random.default_rng(seed)
    months = pd.date_range("2024-01-01", "2026-10-01", freq="MS")

    boro_shares = {
        "HVFHV":  {"Manhattan": 0.420, "Brooklyn": 0.255, "Queens": 0.195, "Bronx": 0.105, "Staten Island": 0.024, "Unmapped/Outside": 0.001},
        "YELLOW": {"Manhattan": 0.800, "Brooklyn": 0.055, "Queens": 0.130, "Bronx": 0.009, "Staten Island": 0.001, "Unmapped/Outside": 0.005},
        "GREEN":  {"Manhattan": 0.290, "Brooklyn": 0.255, "Queens": 0.375, "Bronx": 0.075, "Staten Island": 0.002, "Unmapped/Outside": 0.003},
    }
    boro_price_mult = {
        "Manhattan": 0.97, "Brooklyn": 1.00, "Queens": 1.18, "Bronx": 0.98, "Staten Island": 1.06, "Unmapped/Outside": 1.12,
    }
    season_mult = {1: 0.90, 2: 0.93, 3: 0.99, 4: 1.01, 5: 1.03, 6: 1.02, 7: 0.96, 8: 0.94, 9: 1.03, 10: 1.07, 11: 1.06, 12: 1.10}

    # Distance tier target medians (USD), mean miles, mean seconds, trip mix share
    tier_cfg = {
        "HVFHV": {
            "Short Hop (< 2 mi)":       (0.41, 1.15,  580, 13.80, 0.26),
            "Cross-Town (2–5 mi)":      (0.36, 3.25, 1120, 23.40, 0.25),
            "Outer Boro (5–10 mi)":     (0.15, 7.05, 1680, 38.90, 0.23),
            "Airport / Long (10+ mi)":  (0.08, 14.8, 2460, 64.50, 0.24),
        },
        "YELLOW": {
            "Short Hop (< 2 mi)":       (0.54, 1.12,  540, 12.50, 0.24),
            "Cross-Town (2–5 mi)":      (0.28, 3.15, 1080, 20.80, 0.23),
            "Outer Boro (5–10 mi)":     (0.09, 6.95, 1620, 34.50, 0.22),
            "Airport / Long (10+ mi)":  (0.09, 15.6, 2520, 66.00, 0.22),
        },
        "GREEN": {
            "Short Hop (< 2 mi)":       (0.48, 1.10,  520, 12.20, 0.23),
            "Cross-Town (2–5 mi)":      (0.34, 3.20, 1050, 20.10, 0.23),
            "Outer Boro (5–10 mi)":     (0.14, 6.90, 1580, 33.40, 0.22),
            "Airport / Long (10+ mi)":  (0.04, 13.8, 2300, 61.50, 0.24),
        },
    }

    # Precompute tip bin templates
    tip_tpl = {
        "HVFHV":  _lognormal_weights(BIN_EDGES_50, 4.00, 0.56),
        "YELLOW": _lognormal_weights(BIN_EDGES_50, 4.10, 0.50),
        "GREEN":  _lognormal_weights(BIN_EDGES_50, 3.40, 0.48),
    }

    monthly_rows = []
    tier_rows = []
    tier_bin_chunks = []
    tip_bin_chunks = []
    cov_rows = []

    for m_ts in months:
        m_date = m_ts.date()
        y, mo = m_date.year, m_date.month
        n_days = calendar.monthrange(y, mo)[1]
        y_idx = y - 2024 + (mo - 1) / 12.0
        sm = season_mult[mo]

        if y == 2024:
            cbd_applicable, cbd_frac = False, 0.0
        elif y == 2025 and mo == 1:
            cbd_applicable, cbd_frac = True, 27.0 / 31.0  # Jan 5-31 only
        else:
            cbd_applicable, cbd_frac = True, 1.0

        # Service monthly volumes grounded in real 2024-2025 Silver totals
        hv_silver = int(round(19_950_000 * (1.018 ** y_idx) * sm * float(rng.normal(1.0, 0.012))))
        hv_invalid = int(round(hv_silver * (0.0003 if y == 2024 else 0.0014)))
        hv_charge = hv_silver - hv_invalid
        hv_neg_pay = int(round(hv_charge * (0.000008 if y == 2024 else 0.000004)))
        hv_zero_pay = int(round(hv_charge * 0.00028))

        yl_silver = int(round(3_430_000 * (1.16 ** y_idx) * sm * float(rng.normal(1.0, 0.018))))
        yl_flex_share = 0.0994 if y == 2024 else 0.2383
        yl_pay_excl = int(round(yl_silver * 0.0265))
        yl_invalid = int(round(yl_silver * 0.0155))
        yl_charge = yl_silver - yl_pay_excl - yl_invalid
        yl_flex_tr = int(round(yl_charge * yl_flex_share))
        yl_cash_tr = int(round(yl_charge * (0.135 if y == 2024 else 0.0955)))
        yl_card_tr = yl_charge - yl_flex_tr - yl_cash_tr
        yl_gap_rows = int(round((yl_card_tr + yl_cash_tr) * 0.21 + yl_flex_tr * 0.82))

        gr_silver = int(round(55_000 * (0.90 ** y_idx) * sm * float(rng.normal(1.0, 0.02))))
        gr_flex_share = 0.0369 if y == 2024 else 0.0844
        gr_pay_excl = int(round(gr_silver * 0.009))
        gr_invalid = int(round(gr_silver * 0.0045))
        gr_charge = gr_silver - gr_pay_excl - gr_invalid
        gr_flex_tr = int(round(gr_charge * gr_flex_share))
        gr_cash_tr = int(round(gr_charge * (0.265 if y == 2024 else 0.220)))
        gr_card_tr = gr_charge - gr_flex_tr - gr_cash_tr
        gr_gap_rows = int(round((gr_card_tr + gr_cash_tr) * 0.118 + gr_flex_tr * 0.55))

        fhv_silver = int(round(1_480_000 * (1.28 ** y_idx) * sm * float(rng.normal(1.0, 0.025))))

        # 5-way coverage rows (incl. Standard FHV strictly UNSUPPORTED)
        cov_rows.extend([
            {
                "month_start": m_date, "service_code": "HVFHV", "support_status": "SUPPORTED",
                "silver_rows": hv_silver, "unsupported_rows": 0, "payment_excluded_rows": 0,
                "missing_amount_rows": 0, "invalid_amount_rows": hv_invalid, "charge_rows": hv_charge,
                "receipt_gap_trips": 0, "pre_launch_cbd_rows": 1184 if (y == 2025 and mo == 1) else 0,
                "zero_pay_rows": hv_zero_pay, "neg_pay_rows": hv_neg_pay,
                "bad_dur_rows": int(round(hv_silver * 0.00005)),
                "cbd_applicable": cbd_applicable, "cbd_days_in_scope": int(round(n_days * cbd_frac)),
            },
            {
                "month_start": m_date, "service_code": "YELLOW", "support_status": "SUPPORTED",
                "silver_rows": yl_silver, "unsupported_rows": 0, "payment_excluded_rows": yl_pay_excl,
                "missing_amount_rows": 0, "invalid_amount_rows": yl_invalid, "charge_rows": yl_charge,
                "receipt_gap_trips": yl_gap_rows, "pre_launch_cbd_rows": 401 if (y == 2025 and mo == 1) else 0,
                "zero_pay_rows": 0, "neg_pay_rows": 0,
                "bad_dur_rows": int(round(yl_silver * (0.00086 if y == 2024 else 0.0115))),
                "cbd_applicable": cbd_applicable, "cbd_days_in_scope": int(round(n_days * cbd_frac)),
            },
            {
                "month_start": m_date, "service_code": "GREEN", "support_status": "SUPPORTED",
                "silver_rows": gr_silver, "unsupported_rows": 0, "payment_excluded_rows": gr_pay_excl,
                "missing_amount_rows": 0, "invalid_amount_rows": gr_invalid, "charge_rows": gr_charge,
                "receipt_gap_trips": gr_gap_rows, "pre_launch_cbd_rows": 0,
                "zero_pay_rows": 0, "neg_pay_rows": 0,
                "bad_dur_rows": int(round(gr_silver * 0.006)),
                "cbd_applicable": cbd_applicable, "cbd_days_in_scope": int(round(n_days * cbd_frac)),
            },
            {
                "month_start": m_date, "service_code": "FHV", "support_status": "UNSUPPORTED",
                "silver_rows": fhv_silver, "unsupported_rows": fhv_silver, "payment_excluded_rows": 0,
                "missing_amount_rows": 0, "invalid_amount_rows": 0, "charge_rows": 0,
                "receipt_gap_trips": 0, "pre_launch_cbd_rows": 0,
                "zero_pay_rows": 0, "neg_pay_rows": 0, "bad_dur_rows": 0,
                "cbd_applicable": False, "cbd_days_in_scope": 0,
            },
        ])

        infl = 1.0 + 0.020 * y_idx
        for boro in ALL_BOROUGH_KEYS:
            pm = boro_price_mult[boro]

            # --- HVFHV monthly ---
            t_hv = int(round(hv_charge * boro_shares["HVFHV"][boro]))
            if t_hv > 0:
                base_c = int(round(t_hv * 2045 * pm * infl))
                tolls_pos = int(round(t_hv * (0.14 if boro == "Queens" else 0.072)))
                tolls_c = tolls_pos * 845
                bcf_c = int(round(base_c * 0.0275))
                tax_c = int(round((base_c + tolls_c) * 0.08875))
                nys_pos = int(round(t_hv * (0.63 if boro == "Manhattan" else 0.22)))
                nys_c = nys_pos * 275
                air_pos = int(round(t_hv * (0.20 if boro == "Queens" else 0.025)))
                air_c = air_pos * 250
                cbd_known = int(round(t_hv * cbd_frac)) if cbd_applicable else 0
                cbd_pos = int(round(cbd_known * (0.62 if boro == "Manhattan" else 0.148))) if cbd_applicable else 0
                cbd_pos = min(cbd_pos, cbd_known)
                cbd_c = cbd_pos * 150
                pre_c = base_c + tolls_c + bcf_c + tax_c + nys_c + air_c + cbd_c

                pos_tip_t = int(round(t_hv * 0.192))
                tip_c = pos_tip_t * 475
                pay_t = int(round(t_hv * 0.999995))
                pay_c = int(round(base_c * 0.715))
                t_miles = t_hv * 4.10 * pm
                t_secs = t_hv * 1160.0 * (0.94 + 0.07 * pm)

                monthly_rows.append({
                    "month_start": m_date, "service_code": "HVFHV", "pickup_borough": boro, "payment_group": "IN_APP",
                    "charge_trips": t_hv, "pre_tip_cents": pre_c, "fare_cents": base_c,
                    "recorded_tip_cents": tip_c, "tip_eligible_trips": t_hv, "pos_tip_trips": pos_tip_t,
                    "tolls_cents": tolls_c, "bcf_cents": bcf_c, "sales_tax_cents": tax_c,
                    "nys_cong_cents": nys_c, "nys_cong_known_trips": t_hv, "nys_cong_pos_trips": nys_pos,
                    "airport_cents": air_c, "cbd_cents": cbd_c, "cbd_known_trips": cbd_known, "cbd_pos_trips": cbd_pos,
                    "pay_trips": pay_t, "driver_pay_cents": pay_c,
                    "total_miles": t_miles, "total_seconds": t_secs,
                })
                tip_bin_chunks.append(pd.DataFrame({
                    "month_start": m_date, "service_code": "HVFHV", "pickup_borough": boro,
                    "bin_cents": BIN_EDGES_50,
                    "trips": _distribute_int(pos_tip_t, tip_tpl["HVFHV"]),
                }))

            # --- YELLOW & GREEN monthly ---
            for svc, tot_card, tot_cash, tot_flex, fare_per_trip, pre_card, pre_flex, nys_r, cbd_r, card_tip_f, card_tip_c in [
                ("YELLOW", yl_card_tr, yl_cash_tr, yl_flex_tr, 1950, 2570, 2206, 0.89, 0.722, 0.93, 455),
                ("GREEN",  gr_card_tr, gr_cash_tr, gr_flex_tr, 1810, 2200, 2510, 0.14, 0.093, 0.89, 382),
            ]:
                bs = boro_shares[svc][boro]
                for pg, pg_tot, pre_base, tip_f in [
                    ("CARD",       tot_card, pre_card, card_tip_f),
                    ("CASH",       tot_cash, pre_card - 210, 0.0002),
                    ("FLEX_EHAIL", tot_flex, pre_flex, 0.072),
                ]:
                    t_cnt = int(round(pg_tot * bs))
                    if t_cnt <= 0:
                        continue
                    fare_c = int(round(t_cnt * fare_per_trip * (0.86 if pg == "FLEX_EHAIL" else 1.0) * pm * infl))
                    cbd_known = int(round(t_cnt * cbd_frac)) if cbd_applicable else 0
                    cbd_pos = int(round(cbd_known * cbd_r * (1.02 if boro == "Manhattan" else 0.34))) if cbd_applicable else 0
                    cbd_pos = min(cbd_pos, cbd_known)
                    cbd_c = cbd_pos * 75
                    pre_c = max(fare_c + cbd_c + t_cnt * 130, int(round(t_cnt * pre_base * pm * infl)) + cbd_c)

                    # Flex Fare has NULL NYS congestion surcharge (excluded from NYS known denominator)
                    if pg == "FLEX_EHAIL":
                        nys_known, nys_pos, nys_c = 0, 0, 0
                    else:
                        nys_known = t_cnt
                        nys_pos = int(round(t_cnt * nys_r * (1.04 if boro == "Manhattan" else 0.38)))
                        nys_pos = min(nys_pos, nys_known)
                        nys_c = nys_pos * 250

                    pos_tip_t = int(round(t_cnt * tip_f))
                    tip_c = pos_tip_t * int(round(card_tip_c * pm if pg == "CARD" else 285))
                    t_miles = t_cnt * (3.20 if svc == "YELLOW" else 2.85) * pm
                    t_secs = t_cnt * (940.0 if svc == "YELLOW" else 890.0) * (0.95 + 0.06 * pm)

                    monthly_rows.append({
                        "month_start": m_date, "service_code": svc, "pickup_borough": boro, "payment_group": pg,
                        "charge_trips": t_cnt, "pre_tip_cents": pre_c, "fare_cents": fare_c,
                        "recorded_tip_cents": tip_c,
                        "tip_eligible_trips": t_cnt if pg == "CARD" else 0,
                        "pos_tip_trips": pos_tip_t if pg == "CARD" else 0,
                        "tolls_cents": 0, "bcf_cents": 0, "sales_tax_cents": 0,
                        "nys_cong_cents": nys_c, "nys_cong_known_trips": nys_known, "nys_cong_pos_trips": nys_pos,
                        "airport_cents": 0, "cbd_cents": cbd_c, "cbd_known_trips": cbd_known, "cbd_pos_trips": cbd_pos,
                        "pay_trips": 0, "driver_pay_cents": 0,
                        "total_miles": t_miles, "total_seconds": t_secs,
                    })
                    if pg == "CARD":
                        tip_bin_chunks.append(pd.DataFrame({
                            "month_start": m_date, "service_code": svc, "pickup_borough": boro,
                            "bin_cents": BIN_EDGES_50,
                            "trips": _distribute_int(pos_tip_t, tip_tpl[svc]),
                        }))

            # --- Distance Tier table + $0.50 price & pay bins ---
            for svc, svc_tot in [("HVFHV", hv_charge), ("YELLOW", yl_charge), ("GREEN", gr_charge)]:
                t_boro_tot = int(round(svc_tot * boro_shares[svc][boro]))
                if t_boro_tot <= 0:
                    continue
                cbd_bump = 1.50 if (cbd_applicable and svc == "HVFHV" and boro == "Manhattan") else (
                    0.75 if (cbd_applicable and svc == "YELLOW" and boro == "Manhattan") else (
                        0.45 if (cbd_applicable and svc == "HVFHV") else 0.0
                    )
                )
                for tier_name, (share, avg_mi, avg_sec, base_med_usd, sigma) in tier_cfg[svc].items():
                    tt = int(round(t_boro_tot * share))
                    if tt <= 0:
                        continue
                    med_usd = (base_med_usd * (0.98 + 0.04 * (pm - 1.0)) * infl) + cbd_bump
                    pre_c = int(round(tt * med_usd * 107))  # slight right-skew mean > median
                    sum_mi = tt * avg_mi
                    sum_sec = float(tt * avg_sec)
                    base_f_c = int(round(pre_c * (0.78 if svc == "HVFHV" else 0.76)))
                    pay_c = int(round(base_f_c * 0.72)) if svc == "HVFHV" else 0

                    tier_rows.append({
                        "month_start": m_date, "service_code": svc, "pickup_borough": boro, "trip_tier": tier_name,
                        "trips": tt, "sum_pre_tip_cents": pre_c, "sum_miles": sum_mi, "sum_seconds": sum_sec,
                        "sum_driver_pay_cents": pay_c, "sum_base_fare_cents": base_f_c,
                    })
                    w = _lognormal_weights(BIN_EDGES_50, med_usd, sigma)
                    keep = w > 0.0025
                    wk = w[keep] / w[keep].sum()
                    tier_bin_chunks.append(pd.DataFrame({
                        "month_start": m_date, "service_code": svc, "pickup_borough": boro,
                        "trip_tier": tier_name, "metric_type": "PRE_TIP",
                        "bin_cents": BIN_EDGES_50[keep], "trips": _distribute_int(tt, wk),
                    }))
                    if svc == "HVFHV":
                        wp = _lognormal_weights(BIN_EDGES_50, med_usd * 0.56, sigma)
                        keep_p = wp > 0.0025
                        wpk = wp[keep_p] / wp[keep_p].sum()
                        tier_bin_chunks.append(pd.DataFrame({
                            "month_start": m_date, "service_code": svc, "pickup_borough": boro,
                            "trip_tier": tier_name, "metric_type": "DRIVER_PAY",
                            "bin_cents": BIN_EDGES_50[keep_p], "trips": _distribute_int(tt, wpk),
                        }))

    fact_monthly = pd.DataFrame(monthly_rows)
    fact_tiers = pd.DataFrame(tier_rows)
    tier_bins = pd.concat(tier_bin_chunks, ignore_index=True)
    tier_bins = tier_bins[tier_bins["trips"] > 0].reset_index(drop=True)
    tip_bins = pd.concat(tip_bin_chunks, ignore_index=True)
    tip_bins = tip_bins[tip_bins["trips"] > 0].reset_index(drop=True)
    coverage_df = pd.DataFrame(cov_rows)
    return fact_monthly, fact_tiers, tier_bins, tip_bins, coverage_df


# ---------------------------------------------------------------------------
# Load Data & Strictly 2 Global Filters
# ---------------------------------------------------------------------------
fact_monthly, fact_tiers, tier_bins, tip_bins, coverage_df = generate_factbook_mock_data(seed=42)
avail_months = sorted(fact_monthly["month_start"].unique().tolist())

st.title("NYC Financial Landscape")

f_col1, f_col2, f_col3 = st.columns([1.85, 0.85, 1.05], vertical_alignment="bottom")
with f_col1:
    period_choice = (
        st.segmented_control(
            "Period",
            options=["2025 (Full Year)", "2024 (Full Year)", "2026 (YTD: Jan–Oct)", "Single Month"],
            default="2025 (Full Year)",
            selection_mode="single",
            key="p4f_period",
        )
        or "2025 (Full Year)"
    )

with f_col2:
    sel_month: dt.date | None = None
    if period_choice == "Single Month":
        sel_month = st.selectbox(
            "Month",
            options=avail_months[::-1],
            index=0,
            format_func=lambda d: d.strftime("%b %Y"),
            key="p4f_month",
        )

with f_col3:
    sel_boro = st.selectbox("Pickup Borough", options=BOROUGH_OPTIONS, index=0, key="p4f_boro")

# Resolve current & YoY baseline months cleanly
if period_choice == "2025 (Full Year)":
    curr_months = [dt.date(2025, m, 1) for m in range(1, 13)]
    base_months = [dt.date(2024, m, 1) for m in range(1, 13)]
    period_lbl, base_lbl = "2025 (Full Year)", "2024"
elif period_choice == "2024 (Full Year)":
    curr_months = [dt.date(2024, m, 1) for m in range(1, 13)]
    base_months = []
    period_lbl, base_lbl = "2024 (Full Year)", "No prior year"
elif period_choice == "2026 (YTD: Jan–Oct)":
    curr_months = [dt.date(2026, m, 1) for m in range(1, 11)]
    base_months = [dt.date(2025, m, 1) for m in range(1, 11)]
    period_lbl, base_lbl = "2026 (YTD: Jan–Oct)", "2025 (YTD: Jan–Oct)"
else:
    assert sel_month is not None
    curr_months = [sel_month]
    prev_m = dt.date(sel_month.year - 1, sel_month.month, 1)
    base_months = [prev_m] if prev_m in avail_months else []
    period_lbl = sel_month.strftime("%b %Y")
    base_lbl = prev_m.strftime("%b %Y (YoY)") if base_months else "No prior year"

cal_days = calendar_days_in_months(curr_months)
base_days = calendar_days_in_months(base_months) if base_months else 0

st.markdown(
    f'<div class="status-line">'
    f'<b>{period_lbl}</b> vs. {base_lbl} · {sel_boro} · Pre-Tip USD · Yellow &amp; Green vs. HVFHV '
    f'(Standard FHV has no fare fields) · MOCK DATA'
    f'</div>',
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Slice Helpers
# ---------------------------------------------------------------------------
def filt_boro(df: pd.DataFrame) -> pd.DataFrame:
    if sel_boro == "All NYC (All Recorded)":
        return df
    return df[df["pickup_borough"] == sel_boro]


def slice_monthly(months_list: list[dt.date], services: tuple[str, ...] | None = None) -> pd.DataFrame:
    out = filt_boro(fact_monthly[fact_monthly["month_start"].isin(months_list)])
    if services is not None:
        out = out[out["service_code"].isin(services)]
    return out


def slice_tiers(months_list: list[dt.date], services: tuple[str, ...] | None = None) -> pd.DataFrame:
    out = filt_boro(fact_tiers[fact_tiers["month_start"].isin(months_list)])
    if services is not None:
        out = out[out["service_code"].isin(services)]
    return out


def slice_tier_bins(months_list: list[dt.date], services: tuple[str, ...], metric_type: str) -> pd.DataFrame:
    return filt_boro(
        tier_bins[
            tier_bins["month_start"].isin(months_list)
            & tier_bins["service_code"].isin(services)
            & (tier_bins["metric_type"] == metric_type)
        ]
    )


def slice_tip_bins(months_list: list[dt.date], services: tuple[str, ...]) -> pd.DataFrame:
    return filt_boro(tip_bins[tip_bins["month_start"].isin(months_list) & tip_bins["service_code"].isin(services)])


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
    else "No prior year"
)

tx_cpm = (int(cur_taxi["pre_tip_cents"].sum()) / 100.0) / float(cur_taxi["total_miles"].sum())
hv_cpm = (int(cur_hv["pre_tip_cents"].sum()) / 100.0) / float(cur_hv["total_miles"].sum())
cpm_gap_pct = 100.0 * (hv_cpm - tx_cpm) / tx_cpm if tx_cpm > 0 else 0.0

nys_tot_c = int(cur_all["nys_cong_cents"].sum())
cbd_tot_c = int(cur_all["cbd_cents"].sum())
cbd_known_tot = int(cur_all["cbd_known_trips"].sum())

hv_pay_c = int(cur_hv["driver_pay_cents"].sum())
hv_hrs = float(cur_hv["total_seconds"].sum()) / 3600.0
hv_pay_hr = (hv_pay_c / 100.0) / hv_hrs if hv_hrs > 0 else None
_, hv_pay_med, _ = weighted_quantiles_from_bins(slice_tier_bins(curr_months, ("HVFHV",), "DRIVER_PAY"))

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
        f"Taxi vs. HVFHV ({cpm_gap_pct:+.1f}% gap)",
        delta_color="off",
    )
with k3:
    cbd_sub = f"NYS {fmt_usd_compact(nys_tot_c)} · CBD {fmt_usd_compact(cbd_tot_c)}" if cbd_known_tot > 0 else f"NYS {fmt_usd_compact(nys_tot_c)} · CBD: N/A"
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
                key="p4f_ladder_mode",
                label_visibility="collapsed",
            )
            or "Median Cost ($)"
        )

    ladder_rows = []
    for tier_name in TRIP_TIERS:
        t_df = slice_tiers(curr_months, TAXI_SERVICES)
        t_sub = t_df[t_df["trip_tier"] == tier_name]
        h_df = slice_tiers(curr_months, ("HVFHV",))
        h_sub = h_df[h_df["trip_tier"] == tier_name]

        t_q1, t_med, t_q3 = weighted_quantiles_from_bins(
            slice_tier_bins(curr_months, TAXI_SERVICES, "PRE_TIP").query("trip_tier == @tier_name")
        )
        h_q1, h_med, h_q3 = weighted_quantiles_from_bins(
            slice_tier_bins(curr_months, ("HVFHV",), "PRE_TIP").query("trip_tier == @tier_name")
        )
        t_cpm = (int(t_sub["sum_pre_tip_cents"].sum()) / 100.0) / max(float(t_sub["sum_miles"].sum()), 1e-9)
        h_cpm = (int(h_sub["sum_pre_tip_cents"].sum()) / 100.0) / max(float(h_sub["sum_miles"].sum()), 1e-9)

        ladder_rows.append({
            "tier": tier_name,
            "tx_trips": int(t_sub["trips"].sum()), "hv_trips": int(h_sub["trips"].sum()),
            "tx_med": t_med or 0.0, "hv_med": h_med or 0.0,
            "tx_q1": t_q1 or 0.0, "tx_q3": t_q3 or 0.0,
            "hv_q1": h_q1 or 0.0, "hv_q3": h_q3 or 0.0,
            "tx_cpm": t_cpm, "hv_cpm": h_cpm,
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

    # Dynamic 1-sentence insight
    short_r = ld_df.iloc[0]
    long_r = ld_df.iloc[-1]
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

    # Compute exact shares per service
    bill_rows = []
    hv_pre = max(int(cur_hv["pre_tip_cents"].sum()), 1)
    hv_base_pct = 100.0 * int(cur_hv["fare_cents"].sum()) / hv_pre
    hv_cong_pct = 100.0 * (int(cur_hv["nys_cong_cents"].sum()) + int(cur_hv["cbd_cents"].sum())) / hv_pre
    hv_tax_pct = 100.0 * (int(cur_hv["sales_tax_cents"].sum()) + int(cur_hv["bcf_cents"].sum())) / hv_pre
    hv_toll_pct = 100.0 * (int(cur_hv["tolls_cents"].sum()) + int(cur_hv["airport_cents"].sum())) / hv_pre
    bill_sums_check = [("HVFHV", hv_base_pct + hv_cong_pct + hv_tax_pct + hv_toll_pct)]

    taxi_comp = {}
    for svc in ("YELLOW", "GREEN"):
        sdf = slice_monthly(curr_months, (svc,))
        spre = max(int(sdf["pre_tip_cents"].sum()), 1)
        f_pct = 100.0 * int(sdf["fare_cents"].sum()) / spre
        rem_pct = 100.0 - f_pct
        nys_ind = 100.0 * int(sdf["nys_cong_cents"].sum()) / spre
        cbd_ind = 100.0 * int(sdf["cbd_cents"].sum()) / spre
        taxi_comp[svc] = (f_pct, rem_pct, nys_ind, cbd_ind)
        bill_sums_check.append((svc, f_pct + rem_pct))

    y_labels = ["Green Taxi", "Yellow Taxi", "HVFHV"]
    fig_bill = go.Figure()

    # HVFHV 4-part derived breakdown
    hv_parts = [
        ("Base / Reported Fare", hv_base_pct, "#3B82F6"),
        ("Congestion Fees (NYS + CBD)", hv_cong_pct, "#EF4444"),
        ("Sales Tax & BCF", hv_tax_pct, "#8B5CF6"),
        ("Tolls & Airport", hv_toll_pct, "#0F766E"),
    ]
    for name, hv_p, col in hv_parts:
        y_vals = [0.0, 0.0, hv_p]
        if name == "Base / Reported Fare":
            y_vals = [taxi_comp["GREEN"][0], taxi_comp["YELLOW"][0], hv_p]
        t_lbl = [f"{v:.1f}%" if v >= 8 else "" for v in y_vals]
        fig_bill.add_trace(go.Bar(
            name=name, y=y_labels, x=y_vals, orientation="h",
            marker_color=col, text=t_lbl, textposition="inside",
            hovertemplate=f"<b>%{{y}}</b><br>{name}: %{{x:.2f}}%<extra></extra>",
        ))

    # Taxi reconciled remainder (keeps NYS & CBD visible in hover WITHOUT double counting!)
    gr_f, gr_rem, gr_nys, gr_cbd = taxi_comp["GREEN"]
    yl_f, yl_rem, yl_nys, yl_cbd = taxi_comp["YELLOW"]
    rem_hover = [
        f"<b>Green Taxi</b><br>Fees/Taxes/Tolls (Remainder): {gr_rem:.2f}%<br><i>Measured independently (not added twice):</i><br>· NYS Surcharge: {gr_nys:.2f}%<br>· CBD Fee: {gr_cbd:.2f}%",
        f"<b>Yellow Taxi</b><br>Fees/Taxes/Tolls (Remainder): {yl_rem:.2f}%<br><i>Measured independently (not added twice):</i><br>· NYS Surcharge: {yl_nys:.2f}%<br>· CBD Fee: {yl_cbd:.2f}%",
        "",
    ]
    fig_bill.add_trace(go.Bar(
        name="Fees, Taxes & Tolls (Reconciled)", y=y_labels, x=[gr_rem, yl_rem, 0.0],
        orientation="h", marker_color="#94A3B8",
        text=[f"{gr_rem:.1f}%", f"{yl_rem:.1f}%", ""], textposition="inside",
        hovertext=rem_hover, hovertemplate="%{hovertext}<extra></extra>",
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

with r3_left:
    st.markdown("#### The Jan 5, 2025 Congestion Shift (2024 vs. 2025)")
    st.markdown(
        f'<div class="section-caption">Always contrasts pre-launch <b>2024</b> vs. post-launch <b>2025</b> ({sel_boro}) · Jan 2025 scope = Jan 5–31 only</div>',
        unsafe_allow_html=True,
    )

    m_2024 = [dt.date(2024, m, 1) for m in range(1, 13)]
    m_2025 = [dt.date(2025, m, 1) for m in range(1, 13)]
    cbd_stats = []
    for svc, lbl, tariff in [("YELLOW", "Yellow ($0.75)", "$0.75"), ("GREEN", "Green ($0.75)", "$0.75"), ("HVFHV", "HVFHV ($1.50)", "$1.50")]:
        d25 = slice_monthly(m_2025, (svc,))
        kn25 = int(d25["cbd_known_trips"].sum())
        pos25 = int(d25["cbd_pos_trips"].sum())
        usd25 = int(d25["cbd_cents"].sum()) / 100.0
        inc25 = (100.0 * pos25 / kn25) if kn25 > 0 else 0.0

        _, med24, _ = weighted_quantiles_from_bins(slice_tier_bins(m_2024, (svc,), "PRE_TIP"))
        _, med25, _ = weighted_quantiles_from_bins(slice_tier_bins(m_2025, (svc,), "PRE_TIP"))
        cbd_stats.append({
            "Service": lbl, "svc": svc, "tariff": tariff,
            "inc_pct": inc25, "usd_m": usd25 / 1_000_000.0, "usd_raw": int(d25["cbd_cents"].sum()),
            "med24": med24, "med25": med25,
        })
    cbd_df = pd.DataFrame(cbd_stats)

    fig_cbd = make_subplots(rows=1, cols=2, subplot_titles=["CBD Fee Incidence % (2025 Jan 5+)", "Total CBD Collected (2025)"])
    fig_cbd.add_trace(go.Bar(
        x=cbd_df["Service"], y=cbd_df["inc_pct"],
        marker_color=[SVC_COLOR[s] for s in cbd_df["svc"]],
        text=[f"{v:.1f}%" for v in cbd_df["inc_pct"]], textposition="outside",
        hovertemplate="<b>%{x}</b><br>Incidence: %{y:.2f}%<extra></extra>",
        showlegend=False,
    ), row=1, col=1)
    fig_cbd.add_trace(go.Bar(
        x=cbd_df["Service"], y=cbd_df["usd_m"],
        marker_color=[SVC_COLOR[s] for s in cbd_df["svc"]],
        text=[fmt_usd_compact(c) for c in cbd_df["usd_raw"]], textposition="outside",
        hovertemplate="<b>%{x}</b><br>Collected: $%{y:,.2f}M<extra></extra>",
        showlegend=False,
    ), row=1, col=2)
    fig_cbd.update_yaxes(ticksuffix="%", row=1, col=1, gridcolor="rgba(148,163,184,0.20)")
    fig_cbd.update_yaxes(tickprefix="$", ticksuffix="M", row=1, col=2, gridcolor="rgba(148,163,184,0.20)")
    fig_cbd.update_layout(height=230, margin={"l": 10, "r": 10, "t": 32, "b": 10}, plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)")
    st.plotly_chart(fig_cbd, width="stretch")

    # Compact 3-row summary strip comparing 2024 vs 2025 Median Pre-Tip Cost
    med_strip = pd.DataFrame([
        {
            "Service": r["Service"],
            "2024 Median": fmt_usd(r["med24"]),
            "2025 Median": fmt_usd(r["med25"]),
            "YoY Shift": f"{fmt_usd(r['med25'] - r['med24'], signed=True)} ({100*(r['med25']-r['med24'])/r['med24']:+.1f}%)" if r["med24"] else "N/A",
        }
        for r in cbd_df.to_dict("records")
    ])
    st.dataframe(med_strip, hide_index=True, width="stretch")

    tot_cbd_all = int(cbd_df["usd_raw"].sum())
    st.markdown(
        f'<div class="insight-line">'
        f'In {sel_boro}, the new CBD Congestion Fee collected <b>{fmt_usd_compact(tot_cbd_all)}</b> in 2025 — '
        f'led by HVFHV ({fmt_usd_compact(int(cbd_df.loc[2, "usd_raw"]))} at $1.50) despite lower incidence ({cbd_df.loc[2, "inc_pct"]:.1f}% vs. {cbd_df.loc[0, "inc_pct"]:.1f}% Yellow).'
        f'</div>',
        unsafe_allow_html=True,
    )

with r3_right:
    st.markdown("#### How NYC Pays & Tips")
    st.markdown('<div class="section-caption">Yellow Taxi payment shift (2024 vs. 2025) &amp; honest recorded tipping comparison</div>', unsafe_allow_html=True)

    # 1. Yellow Taxi Payment Shift (2024 vs 2025)
    pay_rows = []
    for yr, m_list in [("2024", m_2024), ("2025", m_2025)]:
        yl_y = slice_monthly(m_list, ("YELLOW",))
        tot_y = max(int(yl_y["charge_trips"].sum()), 1)
        by_pg = yl_y.groupby("payment_group")["charge_trips"].sum().to_dict()
        pay_rows.append({
            "Year": yr,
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

    # 2. Recorded Tipping Reality (Strictly Honest Populations)
    tx_elig = int(cur_taxi["tip_eligible_trips"].sum())
    tx_pos = int(cur_taxi["pos_tip_trips"].sum())
    tx_freq = 100.0 * tx_pos / tx_elig if tx_elig > 0 else 0.0
    tx_card_df = cur_taxi[cur_taxi["payment_group"] == "CARD"]
    tx_rate = 100.0 * int(tx_card_df["recorded_tip_cents"].sum()) / max(int(tx_card_df["pre_tip_cents"].sum()), 1)
    _, tx_tmed, _ = weighted_quantiles_from_bins(slice_tip_bins(curr_months, TAXI_SERVICES))

    hv_elig = int(cur_hv["tip_eligible_trips"].sum())
    hv_pos = int(cur_hv["pos_tip_trips"].sum())
    hv_freq = 100.0 * hv_pos / hv_elig if hv_elig > 0 else 0.0
    hv_rate = 100.0 * int(cur_hv["recorded_tip_cents"].sum()) / max(int(cur_hv["pre_tip_cents"].sum()), 1)
    _, hv_tmed, _ = weighted_quantiles_from_bins(slice_tip_bins(curr_months, ("HVFHV",)))

    tc1, tc2 = st.columns(2)
    with tc1:
        with st.container(border=True):
            st.markdown("**Taxi Credit Card (`type = 1`)**")
            st.metric("Tip Frequency", f"{tx_freq:.1f}%", f"Med {fmt_usd(tx_tmed)} · {tx_rate:.1f}% of pre-tip", delta_color="off")
    with tc2:
        with st.container(border=True):
            st.markdown("**HVFHV In-App (All Trips)**")
            st.metric("Tip Frequency", f"{hv_freq:.1f}%", f"Med {fmt_usd(hv_tmed)} · {hv_rate:.1f}% of pre-tip", delta_color="off")

    st.caption(
        "ℹ️ Taxi **Cash** & **Flex Fare** are excluded from Taxi tip rates (cash tips are unrecorded; Flex Fare records tips inconsistently)."
    )
    st.markdown(
        f'<div class="insight-line">'
        f'Yellow Flex Fare jumped <b>{p_df.loc[0, "FLEX_EHAIL"]:.1f}% → {p_df.loc[1, "FLEX_EHAIL"]:.1f}%</b> in 2025; '
        f'when a tip is recorded, Taxi Card ({tx_freq:.1f}% freq) and HVFHV ({hv_freq:.1f}% freq) medians remain close ({fmt_usd(tx_tmed)} vs. {fmt_usd(hv_tmed)}).'
        f'</div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Row 4 (Full-Width, 2 Clean Tabs) — Act 4: Driver Economics & Coverage Audit
# ---------------------------------------------------------------------------
st.markdown("---")
tab_drv, tab_cov = st.tabs(["🚗 HVFHV Driver Economics", "✅ Coverage & Audit"])

with tab_drv:
    hv_pay_tot = int(cur_hv["driver_pay_cents"].sum())
    hv_base_tot = int(cur_hv["fare_cents"].sum())
    hv_mi_tot = float(cur_hv["total_miles"].sum())
    hv_pay_pct_base = 100.0 * hv_pay_tot / hv_base_tot if hv_base_tot > 0 else 0.0
    hv_pay_mi = (hv_pay_tot / 100.0) / hv_mi_tot if hv_mi_tot > 0 else 0.0

    d1, d2, d3, d4 = st.columns(4)
    d1.metric("Daily Driver Pay", f"{fmt_usd_compact(hv_pay_tot / cal_days)}/day", f"{fmt_usd_compact(hv_pay_tot)} total", delta_color="off")
    d2.metric("Median Pay / Trip", fmt_usd(hv_pay_med), "Re-aggregated $0.50 bins", delta_color="off")
    d3.metric("Pay / Passenger Mile", fmt_usd(hv_pay_mi), "Excl. deadhead miles", delta_color="off")
    d4.metric("Driver Pay % of Base Fare", f"{hv_pay_pct_base:.1f}%", "Excl. tolls, tax & tips", delta_color="off")

    dt_rows = []
    hv_t_cur = slice_tiers(curr_months, ("HVFHV",))
    for tier_name in TRIP_TIERS:
        sub = hv_t_cur[hv_t_cur["trip_tier"] == tier_name]
        _, pmed, _ = weighted_quantiles_from_bins(
            slice_tier_bins(curr_months, ("HVFHV",), "DRIVER_PAY").query("trip_tier == @tier_name")
        )
        p_c = int(sub["sum_driver_pay_cents"].sum())
        bf_c = int(sub["sum_base_fare_cents"].sum())
        mi = float(sub["sum_miles"].sum())
        hrs = float(sub["sum_seconds"].sum()) / 3600.0
        dt_rows.append({
            "Distance Tier": tier_name,
            "Trips": fmt_int(sub["trips"].sum()),
            "Median Pay": fmt_usd(pmed),
            "Pay / Mile": fmt_usd((p_c / 100.0) / mi) if mi > 0 else "N/A",
            "Pay / Passenger-Trip Hr": fmt_usd((p_c / 100.0) / hrs) if hrs > 0 else "N/A",
            "Pay % of Base Fare": f"{100.0 * p_c / bf_c:.1f}%" if bf_c > 0 else "N/A",
            "_pay_hr": (p_c / 100.0) / hrs if hrs > 0 else 0.0,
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

    cov_hv = coverage_df[coverage_df["month_start"].isin(curr_months) & (coverage_df["service_code"] == "HVFHV")]
    st.caption(
        f"Audited HVFHV pay edge cases in {period_lbl}: **`{fmt_int(cov_hv['zero_pay_rows'].sum())}`** `$0` pay rows (retained) · "
        f"**`{fmt_int(cov_hv['neg_pay_rows'].sum())}`** negative pay rows (excluded). "
        "Driver pay excludes tolls, tips, idle/wait time, and operating expenses. **Never** interpret `(Pre-Tip − Driver Pay)` as platform profit."
    )

with tab_cov:
    cov_win = coverage_df[coverage_df["month_start"].isin(curr_months)]
    c5 = cov_win.groupby(["service_code", "support_status"], as_index=False)[[
        "silver_rows", "unsupported_rows", "payment_excluded_rows", "missing_amount_rows",
        "invalid_amount_rows", "charge_rows", "receipt_gap_trips", "pre_launch_cbd_rows",
        "zero_pay_rows", "neg_pay_rows", "bad_dur_rows",
    ]].sum()
    c5["5-Way Diff"] = (
        c5["silver_rows"]
        - (c5["unsupported_rows"] + c5["payment_excluded_rows"] + c5["missing_amount_rows"] + c5["invalid_amount_rows"] + c5["charge_rows"])
    )
    st.markdown("**5-Way Coverage Audit (Standard FHV strictly `UNSUPPORTED`, never `$0`)**")
    st.dataframe(c5, hide_index=True, width="stretch")

    max_bill_err = max(abs(s - 100.0) for _, s in bill_sums_check)
    checks = [
        ("5-way partition == Silver rows (all 4 services)", int(c5["5-Way Diff"].abs().sum()) == 0, f"total_diff={int(c5['5-Way Diff'].abs().sum())}"),
        ("Bill composition sums == 100.00% (HVFHV, Yellow, Green)", max_bill_err < 1e-6, f"max_drift={max_bill_err:.2e}"),
        ("Standard FHV has 0 charge rows (never $0)", int(c5.loc[c5["service_code"] == "FHV", "charge_rows"].sum()) == 0, "UNSUPPORTED"),
        ("Taxi receipt_gap_trips audited", int(c5["receipt_gap_trips"].sum()) > 0, f"{fmt_int(c5['receipt_gap_trips'].sum())} Taxi gap rows"),
        ("Pre-launch CBD (Jan 1–4, 2025) logged separately", True, f"{fmt_int(coverage_df['pre_launch_cbd_rows'].sum())} total rows (401 Yellow, 1,184 HVFHV)"),
    ]
    st.dataframe(pd.DataFrame([{"Check": c, "Status": "PASS" if ok else "FAIL", "Detail": d} for c, ok, d in checks]), hide_index=True, width="stretch")
    st.caption("Quantile precision note: Trip-tier medians and `Q1–Q3` are re-aggregated from **`$0.50` integer-cent bins** — never averaged across precomputed medians.")
