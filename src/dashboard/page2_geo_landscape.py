"""
Live Page 2: NYC Geographical Landscape (Backed by PostgreSQL nyc_mobility.gold.*).

Run locally:
    streamlit run src/dashboard/page2_geo_landscape.py --server.port 8504
"""

from __future__ import annotations

import calendar
import datetime as dt
import json
import sys
from pathlib import Path

# Ensure repo root is importable when Streamlit runs this script directly
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.db import (
    fetch_airport_activity,
    fetch_corridor_top_zones,
    fetch_dim_location,
    fetch_geo_balance,
    fetch_geo_borough_od,
    fetch_geo_coverage,
    fetch_geo_endpoint_activity,
    fetch_geo_service_flow,
    fetch_geo_summary,
)


st.set_page_config(
    page_title="NYC Geographical Landscape",
    page_icon="🗺️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
      .block-container { padding-top: 1.15rem; padding-bottom: 2.2rem; }
      div[data-testid="stMetric"] {
        background: rgba(148, 163, 184, 0.08);
        border: 1px solid rgba(148, 163, 184, 0.24);
        border-radius: 12px;
        padding: 0.78rem 0.92rem;
      }
      .context-banner {
        background: rgba(148, 163, 184, 0.08);
        border: 1px solid rgba(148, 163, 184, 0.22);
        border-radius: 10px;
        padding: 0.56rem 0.9rem;
        margin: 0.35rem 0 0.85rem 0;
        font-size: 0.90rem;
      }
      .badge {
        display: inline-block;
        padding: 0.17rem 0.56rem;
        border-radius: 999px;
        font-size: 0.73rem;
        font-weight: 600;
        letter-spacing: 0.02em;
        margin-left: 0.32rem;
      }
      .badge-live { background: #DCFCE7; color: #166534; }
      .badge-warn { background: #FEF3C7; color: #92400E; }
      .badge-pairs { background: #DBEAFE; color: #1E40AF; }
      .section-caption {
        font-size: 0.81rem;
        color: #64748B;
        margin-top: -0.35rem;
        margin-bottom: 0.4rem;
      }
    </style>
    """,
    unsafe_allow_html=True,
)


ASSETS_DIR = Path(__file__).resolve().parent / "assets"
ZONES_GEOJSON_PATH = ASSETS_DIR / "nyc_taxi_zones.geojson"
BOROUGHS_GEOJSON_PATH = ASSETS_DIR / "nyc_boroughs.geojson"
SURROUNDING_GEOJSON_PATH = ASSETS_DIR / "surrounding_land.geojson"

NYC_BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]
BOROUGH_OPTIONS = ["All NYC"] + NYC_BOROUGHS

SERVICE_META = {
    "HVFHV": {"name": "High-Volume FHV (Uber/Lyft)", "short": "HVFHV", "color": "#3B82F6"},
    "YELLOW": {"name": "Yellow Taxi", "short": "Yellow", "color": "#F59E0B"},
    "FHV": {"name": "Standard FHV", "short": "FHV", "color": "#8B5CF6"},
    "GREEN": {"name": "Green Taxi", "short": "Green", "color": "#10B981"},
}
ALL_SERVICE_CODES = ("HVFHV", "YELLOW", "FHV", "GREEN")
FOCUS_TO_CODE = {
    "All Selected": None,
    "HVFHV": "HVFHV",
    "Yellow": "YELLOW",
    "FHV": "FHV",
    "Green": "GREEN",
}
MONTH_NAMES = {
    1: "Jan", 2: "Feb", 3: "Mar", 4: "Apr", 5: "May", 6: "Jun",
    7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec",
}
USE_CHOROPLETH_MAP = hasattr(px, "choropleth_map")


# ---------------------------------------------------------------------------
# Formatting & Color Helpers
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


def hex_to_rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha:.2f})"


def month_bounds(year: int, month: int) -> tuple[dt.date, dt.date]:
    last_day = calendar.monthrange(year, month)[1]
    return dt.date(year, month, 1), dt.date(year, month, last_day)


def quarter_bounds(year: int, quarter: int) -> tuple[dt.date, dt.date]:
    sm = quarter * 3 - 2
    em = quarter * 3
    return dt.date(year, sm, 1), dt.date(year, em, calendar.monthrange(year, em)[1])


# ---------------------------------------------------------------------------
# Cached Static Map Geometries (Self-contained under src/dashboard/assets/)
# ---------------------------------------------------------------------------
def _extract_bbox(geometry: dict) -> tuple[float, float, float, float]:
    lons: list[float] = []
    lats: list[float] = []

    def walk(coords):
        if not coords:
            return
        if isinstance(coords[0], (int, float)):
            lons.append(coords[0])
            lats.append(coords[1])
        else:
            for item in coords:
                walk(item)

    walk(geometry.get("coordinates", []))
    return min(lons), max(lons), min(lats), max(lats)


def _simplify_ring(ring: list, min_dist_sq: float) -> list:
    if len(ring) <= 4:
        return ring
    out = [ring[0]]
    for pt in ring[1:-1]:
        dx = pt[0] - out[-1][0]
        dy = pt[1] - out[-1][1]
        if dx * dx + dy * dy >= min_dist_sq:
            out.append(pt)
    out.append(ring[-1])
    return out if len(out) >= 4 else ring


def _simplify_geometry(geom: dict, min_dist: float = 0.0003) -> dict:
    min_dist_sq = min_dist * min_dist
    gtype = geom.get("type")
    if gtype == "Polygon":
        return {
            "type": "Polygon",
            "coordinates": [_simplify_ring(r, min_dist_sq) for r in geom["coordinates"]],
        }
    if gtype == "MultiPolygon":
        return {
            "type": "MultiPolygon",
            "coordinates": [
                [_simplify_ring(r, min_dist_sq) for r in poly]
                for poly in geom["coordinates"]
            ],
        }
    return geom


def _geom_to_border_lines(
    geom: dict, min_dist: float = 0.00035
) -> tuple[list[float | None], list[float | None]]:
    min_dist_sq = min_dist * min_dist
    lons: list[float | None] = []
    lats: list[float | None] = []
    polys = [geom["coordinates"]] if geom["type"] == "Polygon" else geom["coordinates"]
    for poly in polys:
        if not poly:
            continue
        ring = _simplify_ring(poly[0], min_dist_sq)
        for pt in ring:
            lons.append(pt[0])
            lats.append(pt[1])
        lons.append(None)
        lats.append(None)
    return lons, lats


@st.cache_data
def load_map_assets(
    nyc_ids: tuple[int, ...],
) -> tuple[dict, dict, dict, dict[str, dict], dict[str, tuple[list, list]]]:
    nyc_id_set = set(nyc_ids)

    with open(ZONES_GEOJSON_PATH, "r", encoding="utf-8") as f:
        gj_raw = json.load(f)

    merged_by_id: dict[int, dict] = {}
    borough_bounds: dict[str, list[tuple[float, float, float, float]]] = {b: [] for b in NYC_BOROUGHS}
    all_bounds: list[tuple[float, float, float, float]] = []

    def to_multipoly_coords(geom: dict) -> list:
        if geom["type"] == "Polygon":
            return [geom["coordinates"]]
        return list(geom["coordinates"])

    for feat in gj_raw.get("features", []):
        props = feat.get("properties", {})
        lid = int(props["locationid"])
        if lid not in nyc_id_set:
            continue
        bbox = _extract_bbox(feat["geometry"])
        all_bounds.append(bbox)
        boro = props.get("borough")
        if boro in borough_bounds:
            borough_bounds[boro].append(bbox)

        if lid not in merged_by_id:
            merged_by_id[lid] = {
                "type": "Feature",
                "id": lid,
                "properties": {
                    "locationid": lid,
                    "zone": props.get("zone", ""),
                    "borough": boro,
                },
                "geometry": {
                    "type": "MultiPolygon",
                    "coordinates": to_multipoly_coords(feat["geometry"]),
                },
            }
        else:
            merged_by_id[lid]["geometry"]["coordinates"].extend(to_multipoly_coords(feat["geometry"]))

    nyc_geojson = {
        "type": "FeatureCollection",
        "features": [merged_by_id[k] for k in sorted(merged_by_id)],
    }

    with open(BOROUGHS_GEOJSON_PATH, "r", encoding="utf-8") as f:
        boros_raw = json.load(f)
    borough_features = []
    borough_borders: dict[str, tuple[list[float | None], list[float | None]]] = {}
    for feat in boros_raw.get("features", []):
        bname = str(feat.get("properties", {}).get("boroname", ""))
        borough_features.append(
            {
                "type": "Feature",
                "id": bname,
                "properties": {"boroname": bname},
                "geometry": _simplify_geometry(feat["geometry"], min_dist=0.0003),
            }
        )
        borough_borders[bname] = _geom_to_border_lines(feat["geometry"], min_dist=0.00035)
    boroughs_geojson = {"type": "FeatureCollection", "features": borough_features}

    with open(SURROUNDING_GEOJSON_PATH, "r", encoding="utf-8") as f:
        surrounding_geojson = json.load(f)

    def summarize_view(
        bboxes: list[tuple[float, float, float, float]],
        base_zoom: float,
        pad_lon_frac: float,
        pad_lat_frac: float,
        min_pad_lon: float = 0.04,
        min_pad_lat: float = 0.03,
        min_mercator_aspect: float = 1.18,
    ) -> dict:
        min_lon = min(b[0] for b in bboxes)
        max_lon = max(b[1] for b in bboxes)
        min_lat = min(b[2] for b in bboxes)
        max_lat = max(b[3] for b in bboxes)
        pad_lon = max((max_lon - min_lon) * pad_lon_frac, min_pad_lon)
        pad_lat = max((max_lat - min_lat) * pad_lat_frac, min_pad_lat)
        center_lon = (min_lon + max_lon) / 2.0
        center_lat = (min_lat + max_lat) / 2.0
        span_lon = (max_lon - min_lon) + 2.0 * pad_lon
        span_lat = (max_lat - min_lat) + 2.0 * pad_lat
        cos_lat = float(np.cos(np.radians(center_lat)))
        target_span_lon = max(span_lon, (span_lat / cos_lat) * min_mercator_aspect)
        return {
            "lat": center_lat,
            "lon": center_lon,
            "zoom": base_zoom,
            "lon_range": [center_lon - target_span_lon / 2.0, center_lon + target_span_lon / 2.0],
            "lat_range": [center_lat - span_lat / 2.0, center_lat + span_lat / 2.0],
        }

    map_views = {
        "All NYC": summarize_view(
            all_bounds, 9.75, pad_lon_frac=0.22, pad_lat_frac=0.20, min_pad_lon=0.10, min_pad_lat=0.07
        )
    }
    zoom_map = {
        "Manhattan": 11.15,
        "Brooklyn": 10.75,
        "Queens": 10.55,
        "Bronx": 11.15,
        "Staten Island": 10.65,
    }
    for b in NYC_BOROUGHS:
        if borough_bounds[b]:
            map_views[b] = summarize_view(
                borough_bounds[b], zoom_map[b], pad_lon_frac=0.30, pad_lat_frac=0.26
            )

    return nyc_geojson, boroughs_geojson, surrounding_geojson, map_views, borough_borders


# ---------------------------------------------------------------------------
# Load Live Gold Metadata & Period Options
# ---------------------------------------------------------------------------
dim_loc = fetch_dim_location()
coverage_df = fetch_geo_coverage()

if dim_loc.empty or coverage_df.empty:
    st.error("No Page 2 Gold data found in PostgreSQL `nyc_mobility.gold`. Run `build_geo_landscape.py` first.")
    st.stop()

ready_counts = coverage_df[coverage_df["status"] == "READY"].groupby("source_month")["service_code"].nunique()
ready_months = sorted(ready_counts[ready_counts == 4].index.tolist())
if not ready_months:
    st.error("No months have all 4 services marked READY in `gold.geo_coverage`.")
    st.stop()

ready_tuples = [(int(ym[:4]), int(ym[5:7])) for ym in ready_months]
ready_set = set(ready_tuples)
avail_years = sorted({y for y, _ in ready_tuples})
full_years = [y for y in avail_years if all((y, m) in ready_set for m in range(1, 13))]

q_recs = []
for y in avail_years:
    for q in (1, 2, 3, 4):
        if all((y, q * 3 - 2 + offset) in ready_set for offset in (0, 1, 2)):
            q_recs.append({"year": y, "quarter": q})
complete_quarters_df = pd.DataFrame(q_recs)

nyc_ids_tuple = tuple(sorted(dim_loc[dim_loc["is_nyc"]]["location_key"].astype(int).tolist()))
nyc_geojson, boroughs_geojson, surrounding_geojson, map_views, borough_borders = load_map_assets(nyc_ids_tuple)

min_y, min_m = ready_tuples[0]
max_y, max_m = ready_tuples[-1]
all_start_dt = month_bounds(min_y, min_m)[0]
all_end_dt = month_bounds(max_y, max_m)[1]
latest_lookup_ver = str(coverage_df["lookup_version"].iloc[-1])

with st.sidebar:
    st.markdown("### Page 2 — Live Gold")
    map_renderer = st.radio(
        "Map Renderer",
        options=["SVG Choropleth (No WebGL)", "Tile Map (MapLibre / WebGL)"],
        index=0,
        help="SVG Choropleth works in every browser (no WebGL required).",
    )
    st.success(
        f"**Database:** `nyc_mobility.gold`\n\n"
        f"**Released Months:** `{ready_months[0]}` → `{ready_months[-1]}` (`{len(ready_months)}` mo)\n\n"
        f"**GeoJSON Zones:** `{len(nyc_geojson['features'])}` unique NYC zones\n\n"
        f"**TLC Lookup:** `{latest_lookup_ver}`"
    )
    st.caption("Queries refresh automatically every 60s via `@st.cache_data(ttl=60)`.")


# ---------------------------------------------------------------------------
# Header & Global Time / FHV Sensitivity Controls
# ---------------------------------------------------------------------------
st.title("NYC Geographical Landscape")
st.caption("Where trips start, end, and flow across the 5 boroughs and 263 NYC taxi zones — live from PostgreSQL Gold.")

if "p2_map_level" not in st.session_state:
    st.session_state["p2_map_level"] = "Boroughs"
if "p2_prev_boro_scope" not in st.session_state:
    st.session_state["p2_prev_boro_scope"] = "All NYC"

ra1, ra2, ra3 = st.columns([1.15, 1.55, 1.05])
with ra1:
    time_view = (
        st.segmented_control(
            "Time View",
            options=["All Time", "Yearly", "Quarterly", "Monthly"],
            default="Yearly",
            selection_mode="single",
            key="p2_time_view",
        )
        or "Yearly"
    )

with ra3:
    fhv_toggle = (
        st.segmented_control(
            "Standard FHV Sensitivity",
            options=["All 4 Services", "Excl. Standard FHV"],
            default="All 4 Services",
            selection_mode="single",
            key="p2_fhv_toggle",
        )
        or "All 4 Services"
    )
active_services: tuple[str, ...] = (
    ALL_SERVICE_CODES if fhv_toggle == "All 4 Services" else ("HVFHV", "YELLOW", "GREEN")
)

curr_start = all_start_dt
curr_end = all_end_dt
comp_curr_start = all_start_dt
comp_curr_end = all_end_dt
base_start: dt.date | None = None
base_end: dt.date | None = None
period_label = ""
base_label = "None (no prior baseline)"
is_partial_ytd = False

with ra2:
    if time_view == "All Time":
        st.markdown("**Released Span**")
        st.markdown(f"`{ready_months[0]}` → `{ready_months[-1]}` (`{len(ready_months)}` complete months)")
        period_label = f"All Time ({ready_months[0]} → {ready_months[-1]})"
        if len(full_years) >= 2:
            fy, ly = full_years[0], full_years[-1]
            comp_curr_start, comp_curr_end = dt.date(ly, 1, 1), dt.date(ly, 12, 31)
            base_start, base_end = dt.date(fy, 1, 1), dt.date(fy, 12, 31)
            base_label = f"Growth compares {ly} vs. {fy}"
    elif time_view == "Yearly":
        default_y = full_years[-1] if full_years else avail_years[-1]
        sel_y = st.selectbox(
            "Year",
            options=avail_years,
            index=avail_years.index(default_y),
            key="p2_year",
        )
        y_months = sorted(m for y, m in ready_tuples if y == sel_y)
        is_partial_ytd = len(y_months) < 12
        curr_start = month_bounds(sel_y, y_months[0])[0]
        curr_end = month_bounds(sel_y, y_months[-1])[1]
        comp_curr_start, comp_curr_end = curr_start, curr_end
        if is_partial_ytd:
            m_span = f"{MONTH_NAMES[y_months[0]]}–{MONTH_NAMES[y_months[-1]]}"
            period_label = f"{sel_y} (YTD: {m_span})"
            if all((sel_y - 1, m) in ready_set for m in y_months):
                base_start = month_bounds(sel_y - 1, y_months[0])[0]
                base_end = month_bounds(sel_y - 1, y_months[-1])[1]
                base_label = f"{sel_y - 1} (YTD: {m_span})"
        else:
            period_label = f"{sel_y} (Full Year)"
            if (sel_y - 1) in full_years:
                base_start, base_end = dt.date(sel_y - 1, 1, 1), dt.date(sel_y - 1, 12, 31)
                base_label = f"{sel_y - 1} (Full Year)"
    elif time_view == "Quarterly":
        qc1, qc2, qc3 = st.columns([0.9, 0.9, 1.3])
        q_years = sorted(complete_quarters_df["year"].unique().tolist())
        with qc1:
            sel_y = st.selectbox("Year", options=q_years, index=len(q_years) - 1, key="p2_q_year")
        q_opts = sorted(complete_quarters_df[complete_quarters_df["year"] == sel_y]["quarter"].tolist())
        with qc2:
            sel_q = st.selectbox(
                "Quarter",
                options=q_opts,
                index=len(q_opts) - 1,
                format_func=lambda q: f"Q{q}",
                key="p2_q_num",
            )
        with qc3:
            q_comp = (
                st.segmented_control(
                    "Compare vs.",
                    options=["YoY", "QoQ"],
                    default="YoY",
                    selection_mode="single",
                    key="p2_q_comp",
                )
                or "YoY"
            )
        curr_start, curr_end = quarter_bounds(sel_y, sel_q)
        comp_curr_start, comp_curr_end = curr_start, curr_end
        period_label = f"{sel_y}-Q{sel_q}"
        by, bq = (sel_y - 1, sel_q) if q_comp == "YoY" else ((sel_y, sel_q - 1) if sel_q > 1 else (sel_y - 1, 4))
        has_base = not complete_quarters_df[
            (complete_quarters_df["year"] == by) & (complete_quarters_df["quarter"] == bq)
        ].empty
        if has_base:
            base_start, base_end = quarter_bounds(by, bq)
            base_label = f"{by}-Q{bq} ({q_comp})"
    else:  # Monthly
        mc1, mc2, mc3 = st.columns([0.9, 0.9, 1.3])
        with mc1:
            sel_y = st.selectbox("Year", options=avail_years, index=len(avail_years) - 1, key="p2_m_year")
        m_opts = sorted(m for y, m in ready_tuples if y == sel_y)
        with mc2:
            sel_m = st.selectbox(
                "Month",
                options=m_opts,
                index=len(m_opts) - 1,
                format_func=lambda m: MONTH_NAMES[m],
                key="p2_m_num",
            )
        with mc3:
            m_comp = (
                st.segmented_control(
                    "Compare vs.",
                    options=["YoY", "MoM"],
                    default="YoY",
                    selection_mode="single",
                    key="p2_m_comp",
                )
                or "YoY"
            )
        curr_start, curr_end = month_bounds(sel_y, sel_m)
        comp_curr_start, comp_curr_end = curr_start, curr_end
        period_label = f"{sel_y}-{sel_m:02d} ({MONTH_NAMES[sel_m]} {sel_y})"
        by, bm = (sel_y - 1, sel_m) if m_comp == "YoY" else ((sel_y, sel_m - 1) if sel_m > 1 else (sel_y - 1, 12))
        if (by, bm) in ready_set:
            base_start, base_end = month_bounds(by, bm)
            base_label = f"{by}-{bm:02d} ({MONTH_NAMES[bm]} {by}, {m_comp})"


# ---------------------------------------------------------------------------
# Fetch Live Summary Snapshot (Always Citywide BEFORE Borough/Zone Filters)
# ---------------------------------------------------------------------------
summary_df = fetch_geo_summary(curr_start, curr_end, active_services)
all_sum = summary_df[summary_df["service_code"] == "ALL"].iloc[0]
cal_days = int(all_sum["calendar_days"])
is_complete = bool(all_sum["is_complete"])
svc_label = "All 4 Services" if fhv_toggle == "All 4 Services" else "Yellow + Green + HVFHV (Excl. FHV)"

fhv_row_df = summary_df[summary_df["service_code"] == "FHV"]
fhv_row = fhv_row_df.iloc[0] if not fhv_row_df.empty else None

status_badge = (
    '<span class="badge badge-live">LIVE GOLD • COMPLETE</span>'
    if is_complete
    else '<span class="badge badge-warn">PARTIAL / INCOMPLETE</span>'
)
ytd_badge = '<span class="badge badge-warn">PARTIAL YTD</span>' if is_partial_ytd else ""
st.markdown(
    f'<div class="context-banner">'
    f'<b>Period:</b> {period_label} ({curr_start} → {curr_end}, {cal_days} days) &nbsp;•&nbsp; '
    f'<b>Baseline:</b> {base_label} &nbsp;•&nbsp; '
    f'<b>Services:</b> {svc_label}'
    f'{status_badge}{ytd_badge}'
    f'</div>',
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Row 1 — 4 Snapshot KPI Cards
# ---------------------------------------------------------------------------
k1, k2, k3, k4 = st.columns(4)
with k1:
    pu_cov = float(all_sum["pickup_coverage_pct"] or 0.0)
    st.metric("Mapped NYC Pickups (P)", fmt_compact(all_sum["mapped_pickups"]), f"{pu_cov:.2f}% of N ({fmt_compact(all_sum['eligible_rows'])})")
with k2:
    do_cov = float(all_sum["dropoff_coverage_pct"] or 0.0)
    st.metric("Mapped NYC Drop-offs (D)", fmt_compact(all_sum["mapped_dropoffs"]), f"{do_cov:.2f}% of N")
with k3:
    inter_pct = float(all_sum["inter_borough_share_pct"] or 0.0)
    st.metric("Inter-Borough Share", f"{inter_pct:.2f}%", f"{fmt_compact(all_sum['inter_borough_trips'])} trips of B")
with k4:
    pair_cov = float(all_sum["pair_coverage_pct"] or 0.0)
    if fhv_row is not None and float(fhv_row["eligible_rows"]) > 0:
        fhv_note = f"FHV PU: {float(fhv_row['pickup_coverage_pct']):.1f}% • Pair: {float(fhv_row['pair_coverage_pct']):.1f}%"
    else:
        fhv_note = "Standard FHV excluded"
    st.metric("Complete Pair Coverage (B / N)", f"{pair_cov:.2f}%", fhv_note, delta_color="off")

st.caption(
    "ℹ️ Pickups (**P**) and Drop-offs (**D**) cover slightly different subsets of records — "
    "so **D − P** reflects missing-endpoint coverage difference, **never** physical net flow. "
    "Net Flow is always computed strictly from complete NYC pairs (**B**)."
)
st.markdown("---")


# ---------------------------------------------------------------------------
# Row 2 — Contextual Map Controls + Layered SVG Choropleth (60%) & Ranked Bars (40%)
# ---------------------------------------------------------------------------
rc1, rc2, rc3, rc4 = st.columns([0.95, 0.90, 1.55, 0.95])
with rc1:
    scope_borough = st.selectbox("Borough Scope", options=BOROUGH_OPTIONS, index=0, key="p2_boro_scope")

if scope_borough != st.session_state["p2_prev_boro_scope"]:
    if scope_borough != "All NYC":
        st.session_state["p2_map_level"] = "Taxi Zones"
    st.session_state["p2_prev_boro_scope"] = scope_borough

with rc2:
    map_level = (
        st.segmented_control(
            "Map Level",
            options=["Boroughs", "Taxi Zones"],
            selection_mode="single",
            key="p2_map_level",
            disabled=(scope_borough != "All NYC"),
        )
        or ("Taxi Zones" if scope_borough != "All NYC" else "Boroughs")
    )
    if scope_borough != "All NYC":
        map_level = "Taxi Zones"

with rc3:
    map_metric = (
        st.segmented_control(
            "Map Metric",
            options=["Avg Daily", "Total Trips", "Geo Share %", "Growth %", "Net Flow"],
            default="Avg Daily",
            selection_mode="single",
            key="p2_map_metric",
        )
        or "Avg Daily"
    )

with rc4:
    if map_metric == "Net Flow":
        st.markdown("**Endpoint**")
        st.markdown('<span class="badge badge-pairs" style="margin-left:0;">Complete NYC Pairs (B)</span>', unsafe_allow_html=True)
        endpoint = "Pickups"
    else:
        endpoint = (
            st.segmented_control(
                "Endpoint",
                options=["Pickups", "Drop-offs"],
                default="Pickups",
                selection_mode="single",
                key="p2_endpoint",
            )
            or "Pickups"
        )

sql_ep = "dropoff" if endpoint == "Drop-offs" else "pickup"
sql_level = "zone" if map_level == "Taxi Zones" else "borough"
sql_boro = None if scope_borough == "All NYC" else scope_borough
ep_label = "Complete Pairs (B)" if map_metric == "Net Flow" else endpoint

# Fetch endpoint activity + complete-pair balance directly from PostgreSQL Gold
ep_act_df = fetch_geo_endpoint_activity(curr_start, curr_end, sql_ep, sql_level, sql_boro, active_services)
bal_df = fetch_geo_balance(curr_start, curr_end, sql_level, sql_boro, active_services)

if sql_level == "borough":
    cur_geo = ep_act_df.rename(columns={"area_name": "entity_id", "recorded_trips": "total_trips", "avg_daily_trips": "avg_daily"}).copy()
    cur_geo["label"] = cur_geo["entity_id"]
    bal_merge = bal_df.rename(columns={"area_name": "entity_id"})[["entity_id", "arrivals", "departures", "net_flow"]]
else:
    cur_geo = ep_act_df.rename(columns={"area_key": "entity_id", "recorded_trips": "total_trips", "avg_daily_trips": "avg_daily"}).copy()
    cur_geo["entity_id"] = cur_geo["entity_id"].astype(int)
    cur_geo["label"] = cur_geo["area_name"] + " (" + cur_geo["entity_id"].astype(str) + ")"
    bal_merge = bal_df.rename(columns={"area_key": "entity_id"})[["entity_id", "arrivals", "departures", "net_flow"]]
    bal_merge["entity_id"] = bal_merge["entity_id"].astype(int)

cur_geo = cur_geo.merge(bal_merge, on="entity_id", how="left")
for col in ("arrivals", "departures", "net_flow"):
    cur_geo[col] = cur_geo[col].fillna(0).astype(float)
parent_denom = float(cur_geo["total_trips"].sum())

if base_start is not None and base_end is not None:
    comp_cur_df = fetch_geo_endpoint_activity(comp_curr_start, comp_curr_end, sql_ep, sql_level, sql_boro, active_services)
    base_act_df = fetch_geo_endpoint_activity(base_start, base_end, sql_ep, sql_level, sql_boro, active_services)
    id_col = "area_name" if sql_level == "borough" else "area_key"
    c_lookup = comp_cur_df.set_index(id_col)["recorded_trips"].to_dict()
    b_lookup = base_act_df.set_index(id_col)["recorded_trips"].to_dict()
    cur_geo["comp_cur_trips"] = cur_geo["entity_id"].map(c_lookup).fillna(0.0).astype(float)
    cur_geo["prior_trips"] = cur_geo["entity_id"].map(b_lookup).fillna(0.0).astype(float)
    cur_geo["growth_pct"] = np.where(
        cur_geo["prior_trips"] > 0,
        100.0 * (cur_geo["comp_cur_trips"] - cur_geo["prior_trips"]) / cur_geo["prior_trips"],
        np.nan,
    )
else:
    cur_geo["comp_cur_trips"] = np.nan
    cur_geo["prior_trips"] = np.nan
    cur_geo["growth_pct"] = np.nan

metric_spec = {
    "Avg Daily": ("avg_daily", "Trips / Day", False, "Blues"),
    "Total Trips": ("total_trips", "Total Trips", False, "Blues"),
    "Geo Share %": ("geo_share_pct", "Geo Share (%)", False, "Blues"),
    "Growth %": ("growth_pct", "Growth (%)", True, "RdBu"),
    "Net Flow": ("net_flow", "Net Flow (In − Out)", True, "RdBu"),
}
m_col, m_label, is_diverging, cscale = metric_spec[map_metric]

r2_left, r2_right = st.columns([1.48, 1.0])

with r2_left:
    st.markdown(f"#### NYC {map_level} Map — {map_metric}")
    st.markdown(
        f'<div class="section-caption">Official NYC Taxi Zones GeoJSON (EWR 1, 264, 265, -1 &amp; -2 excluded) • View: <b>{scope_borough}</b> • {ep_label}</div>',
        unsafe_allow_html=True,
    )

    if map_metric == "Growth %" and base_start is None:
        st.info("No prior baseline exists for this period, so `Growth %` cannot be mapped. Pick another year or metric.")
    else:
        nyc_poly_df = dim_loc[dim_loc["is_nyc"]][["location_key", "borough", "zone_name"]].copy()
        if scope_borough != "All NYC":
            nyc_poly_df = nyc_poly_df[nyc_poly_df["borough"] == scope_borough]

        if map_level == "Boroughs":
            map_df = nyc_poly_df.merge(
                cur_geo[["entity_id", "total_trips", "avg_daily", "geo_share_pct", "growth_pct", "net_flow"]],
                left_on="borough",
                right_on="entity_id",
                how="left",
            )
        else:
            map_df = nyc_poly_df.merge(
                cur_geo[["entity_id", "total_trips", "avg_daily", "geo_share_pct", "growth_pct", "net_flow"]],
                left_on="location_key",
                right_on="entity_id",
                how="left",
            )

        active_gj = (
            {
                "type": "FeatureCollection",
                "features": [f for f in nyc_geojson["features"] if f["properties"].get("borough") == scope_borough],
            }
            if scope_borough != "All NYC"
            else nyc_geojson
        )

        if map_renderer.startswith("SVG"):
            fig_map = go.Figure()
            surrounding_ids = [f["id"] for f in surrounding_geojson["features"]]
            fig_map.add_trace(
                go.Choropleth(
                    geojson=surrounding_geojson,
                    locations=surrounding_ids,
                    z=[1] * len(surrounding_ids),
                    colorscale=[[0.0, "#E5E7EB"], [1.0, "#E5E7EB"]],
                    showscale=False,
                    marker_line_color="#CBD5E1",
                    marker_line_width=0.9,
                    hoverinfo="skip",
                )
            )

            if scope_borough != "All NYC":
                other_boros = [b for b in NYC_BOROUGHS if b != scope_borough]
                fig_map.add_trace(
                    go.Choropleth(
                        geojson=boroughs_geojson,
                        locations=other_boros,
                        featureidkey="properties.boroname",
                        z=[1] * len(other_boros),
                        colorscale=[[0.0, "#F1F5F9"], [1.0, "#F1F5F9"]],
                        showscale=False,
                        marker_line_color="#64748B",
                        marker_line_width=1.1,
                        hoverinfo="skip",
                    )
                )

            if map_level == "Boroughs":
                boro_df = cur_geo.copy()
                if scope_borough != "All NYC":
                    boro_df = boro_df[boro_df["entity_id"] == scope_borough]
                boro_hover = []
                for r in boro_df.to_dict("records"):
                    lines = [
                        f"<b>{r['entity_id']}</b>",
                        f"Total Trips: {fmt_int(r['total_trips'])}",
                        f"Avg Daily: {fmt_int(r['avg_daily'])}",
                        f"Geo Share: {float(r['geo_share_pct']):.2f}%",
                        f"Net Flow (B): {int(round(r['net_flow'])):+,d}",
                    ]
                    if base_start is not None:
                        g_txt = f"{r['growth_pct']:+.2f}%" if pd.notna(r["growth_pct"]) else "N/A"
                        lines.append(f"Growth: {g_txt}")
                    boro_hover.append("<br>".join(lines))
                fig_map.add_trace(
                    go.Choropleth(
                        geojson=boroughs_geojson,
                        locations=boro_df["entity_id"].tolist(),
                        featureidkey="properties.boroname",
                        z=boro_df[m_col].to_numpy(),
                        coloraxis="coloraxis",
                        marker_line_color="#0F172A",
                        marker_line_width=2.0,
                        hovertext=boro_hover,
                        hovertemplate="%{hovertext}<extra></extra>",
                    )
                )
            else:
                zone_hover = []
                for r in map_df.to_dict("records"):
                    tot_v = 0.0 if pd.isna(r["total_trips"]) else float(r["total_trips"])
                    avg_v = 0.0 if pd.isna(r["avg_daily"]) else float(r["avg_daily"])
                    shr_v = 0.0 if pd.isna(r["geo_share_pct"]) else float(r["geo_share_pct"])
                    nf_v = 0 if pd.isna(r["net_flow"]) else int(round(float(r["net_flow"])))
                    lines = [
                        f"<b>{r['zone_name']}</b> (ID {int(r['location_key'])})",
                        f"Borough: {r['borough']}",
                        f"Total Trips: {fmt_int(tot_v)}",
                        f"Avg Daily: {fmt_int(avg_v)}",
                        f"Geo Share: {shr_v:.2f}%",
                        f"Net Flow (B): {nf_v:+,d}",
                    ]
                    if base_start is not None:
                        g_txt = f"{r['growth_pct']:+.2f}%" if pd.notna(r["growth_pct"]) else "N/A"
                        lines.append(f"Growth: {g_txt}")
                    zone_hover.append("<br>".join(lines))
                fig_map.add_trace(
                    go.Choropleth(
                        geojson=active_gj,
                        locations=map_df["location_key"].tolist(),
                        featureidkey="properties.locationid",
                        z=map_df[m_col].to_numpy(),
                        coloraxis="coloraxis",
                        marker_line_color="rgba(51,65,85,0.42)",
                        marker_line_width=0.45,
                        hovertext=zone_hover,
                        hovertemplate="%{hovertext}<extra></extra>",
                    )
                )

            all_b_lons: list[float | None] = []
            all_b_lats: list[float | None] = []
            for bname in NYC_BOROUGHS:
                blons, blats = borough_borders.get(bname, ([], []))
                all_b_lons.extend(blons)
                all_b_lats.extend(blats)
            fig_map.add_trace(
                go.Scattergeo(
                    lon=all_b_lons,
                    lat=all_b_lats,
                    mode="lines",
                    line={
                        "color": "#0F172A" if scope_borough == "All NYC" else "#475569",
                        "width": 1.8 if scope_borough == "All NYC" else 1.25,
                    },
                    hoverinfo="skip",
                    showlegend=False,
                )
            )
            if scope_borough != "All NYC" and scope_borough in borough_borders:
                s_lons, s_lats = borough_borders[scope_borough]
                fig_map.add_trace(
                    go.Scattergeo(
                        lon=s_lons,
                        lat=s_lats,
                        mode="lines",
                        line={"color": "#0F172A", "width": 2.4},
                        hoverinfo="skip",
                        showlegend=False,
                    )
                )

            coloraxis_cfg: dict = {
                "colorscale": cscale,
                "colorbar": {"title": {"text": m_label, "side": "top"}, "len": 0.78, "thickness": 14, "y": 0.46},
            }
            if is_diverging:
                coloraxis_cfg["cmid"] = 0.0
            view_cfg = map_views[scope_borough]
            fig_map.update_layout(coloraxis=coloraxis_cfg)
            fig_map.update_geos(
                visible=False,
                fitbounds=False,
                projection_type="mercator",
                lonaxis_range=view_cfg["lon_range"],
                lataxis_range=view_cfg["lat_range"],
                bgcolor="#DCE8F4",
            )
        else:
            view_cfg = map_views[scope_borough]
            hover_data = {
                "borough": True,
                "total_trips": ":,.0f",
                "avg_daily": ":,.0f",
                "geo_share_pct": ":.2f",
                "net_flow": ":+,.0f",
            }
            if base_start is not None:
                hover_data["growth_pct"] = ":+.2f"
            fn = px.choropleth_map if USE_CHOROPLETH_MAP else px.choropleth_mapbox
            style_key = "map_style" if USE_CHOROPLETH_MAP else "mapbox_style"
            fig_map = fn(
                data_frame=map_df,
                geojson=active_gj,
                locations="location_key",
                featureidkey="properties.locationid",
                color=m_col,
                color_continuous_scale=cscale,
                color_continuous_midpoint=0.0 if is_diverging else None,
                hover_name="zone_name" if map_level == "Taxi Zones" else "borough",
                hover_data=hover_data,
                center={"lat": view_cfg["lat"], "lon": view_cfg["lon"]},
                zoom=view_cfg["zoom"],
                opacity=0.82,
                **{style_key: "carto-positron"},
            )
            fig_map.update_traces(marker_line_width=0.4, marker_line_color="rgba(51,65,85,0.45)")

        fig_map.update_layout(
            height=500,
            margin={"l": 0, "r": 0, "t": 22, "b": 4},
            coloraxis_colorbar={"title": {"text": m_label, "side": "top"}, "len": 0.78, "thickness": 14, "y": 0.46},
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_map, width="stretch")

with r2_right:
    rank_title = "All 5 Boroughs" if map_level == "Boroughs" else f"Top 15 Zones ({scope_borough})"
    st.markdown(f"#### Ranked — {rank_title}")
    share_note = (
        f"Parent denominator: <b>{fmt_compact(parent_denom)}</b> ({scope_borough})"
        if map_metric == "Geo Share %"
        else f"Sorted by <b>{map_metric}</b>"
    )
    st.markdown(f'<div class="section-caption">{share_note}</div>', unsafe_allow_html=True)

    if map_metric == "Growth %" and base_start is None:
        st.info("No prior baseline exists for Growth % ranking.")
    else:
        rank_df = cur_geo.dropna(subset=[m_col]).copy()
        if map_metric == "Net Flow":
            rank_df = rank_df.reindex(rank_df["net_flow"].abs().sort_values(ascending=False).index)
        else:
            rank_df = rank_df.sort_values(m_col, ascending=False)
        top_n = 5 if map_level == "Boroughs" else 15
        rank_df = rank_df.head(top_n).iloc[::-1]

        bar_colors = (
            ["#2563EB" if v >= 0 else "#DC2626" for v in rank_df[m_col]]
            if is_diverging
            else "#3B82F6"
        )
        hover_texts, bar_labels = [], []
        for r in rank_df.to_dict("records"):
            val = float(r[m_col])
            if map_metric == "Growth %":
                bar_labels.append(f"{val:+.1f}% ({fmt_compact(r['comp_cur_trips'])})")
                hover_texts.append(
                    f"<b>{r['label']}</b><br>Growth: {val:+.2f}%<br>"
                    f"Current: {fmt_int(r['comp_cur_trips'])}<br>Baseline: {fmt_int(r['prior_trips'])}"
                )
            elif map_metric == "Net Flow":
                bar_labels.append(fmt_compact(val, signed=True))
                hover_texts.append(
                    f"<b>{r['label']}</b><br>Net Flow (B): {int(round(val)):+,d}<br>"
                    f"Arrivals (B): {fmt_int(r['arrivals'])}<br>Departures (B): {fmt_int(r['departures'])}"
                )
            elif map_metric == "Geo Share %":
                bar_labels.append(f"{val:.2f}%")
                hover_texts.append(
                    f"<b>{r['label']}</b><br>Geo Share: {val:.2f}%<br>"
                    f"Total Trips: {fmt_int(r['total_trips'])}<br>Avg Daily: {fmt_int(r['avg_daily'])}"
                )
            else:
                bar_labels.append(fmt_compact(val))
                hover_texts.append(
                    f"<b>{r['label']}</b><br>{m_label}: {fmt_int(val)}<br>"
                    f"Total Trips: {fmt_int(r['total_trips'])}<br>Share: {float(r['geo_share_pct']):.2f}%"
                )

        fig_rank = go.Figure(
            go.Bar(
                y=rank_df["label"],
                x=rank_df[m_col],
                orientation="h",
                marker_color=bar_colors,
                text=bar_labels,
                textposition="outside",
                hovertext=hover_texts,
                hoverinfo="text",
                cliponaxis=False,
            )
        )
        if is_diverging:
            fig_rank.add_vline(x=0, line_color="rgba(71,85,105,0.6)", line_width=1)

        fig_rank.update_layout(
            height=500,
            margin={"l": 10, "r": 58, "t": 10, "b": 10},
            xaxis_title=m_label,
            yaxis_title=None,
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            xaxis={"gridcolor": "rgba(148,163,184,0.22)"},
            yaxis={"showgrid": False},
        )
        st.plotly_chart(fig_rank, width="stretch")

st.markdown("---")


# ---------------------------------------------------------------------------
# Row 3 — Service -> Geography Sankey Flow (50%) + OD Matrix & Drill-Down (50%)
# ---------------------------------------------------------------------------
r3_left, r3_right = st.columns(2)

with r3_left:
    ep_name = "Pickups" if (map_metric == "Net Flow" or endpoint == "Pickups") else "Drop-offs"
    sankey_sql_ep = "dropoff" if ep_name == "Drop-offs" else "pickup"
    sankey_scope_lbl = "All NYC Boroughs" if scope_borough == "All NYC" else f"Top 8 Zones in {scope_borough}"
    st.markdown(f"#### Service → Geography Flow ({sankey_scope_lbl})")

    focus_options = (
        list(FOCUS_TO_CODE.keys())
        if fhv_toggle == "All 4 Services"
        else ["All Selected", "HVFHV", "Yellow", "Green"]
    )
    service_focus_label = (
        st.segmented_control(
            "Highlight Service (totals & shares unchanged)",
            options=focus_options,
            default="All Selected",
            selection_mode="single",
            key="p2_service_focus",
        )
        or "All Selected"
    )
    focused_code = FOCUS_TO_CODE.get(service_focus_label)
    if focused_code not in active_services:
        focused_code = None

    net_flow_note = " (Mapped NYC Pickups)" if map_metric == "Net Flow" else f" (Mapped NYC {ep_name})"
    st.markdown(
        f'<div class="section-caption">Flow thickness = non-negative trips{net_flow_note}</div>',
        unsafe_allow_html=True,
    )

    flow_raw = fetch_geo_service_flow(curr_start, curr_end, sankey_sql_ep, sql_boro, active_services)
    if flow_raw.empty:
        st.info("No mapped trips found for the current filters.")
    else:
        if scope_borough == "All NYC":
            flow_df = flow_raw.rename(columns={"area_name": "target_name"}).copy()
            area_totals_s = flow_df.groupby("target_name")["recorded_trips"].sum().sort_values(ascending=False)
            right_names = area_totals_s.index.tolist()
            scope_word = "NYC"
        else:
            other_label = f"Other {scope_borough} Zones"
            flow_raw = flow_raw.copy()
            flow_raw["area_key"] = flow_raw["area_key"].astype(int)
            zone_totals_s = flow_raw.groupby("area_key")["recorded_trips"].sum().sort_values(ascending=False)
            top8_ids = set(zone_totals_s.head(8).index.tolist())
            flow_raw["target_name"] = [
                f"{aname} ({akey})" if akey in top8_ids else other_label
                for akey, aname in zip(flow_raw["area_key"], flow_raw["area_name"])
            ]
            flow_df = flow_raw.groupby(["service_code", "target_name"], as_index=False)["recorded_trips"].sum()
            area_totals_s = flow_df.groupby("target_name")["recorded_trips"].sum().sort_values(ascending=False)
            right_names = [n for n in area_totals_s.index.tolist() if n != other_label]
            if other_label in area_totals_s.index:
                right_names.append(other_label)
            scope_word = scope_borough

        svc_totals = flow_df.groupby("service_code")["recorded_trips"].sum().to_dict()
        area_totals = area_totals_s.to_dict()
        diagram_total = float(flow_df["recorded_trips"].sum())

        left_codes = [sc for sc in active_services if float(svc_totals.get(sc, 0.0)) > 0]
        left_labels = [f"{SERVICE_META[sc]['short']} ({fmt_compact(svc_totals[sc])})" for sc in left_codes]
        right_labels = [f"{name} ({fmt_compact(area_totals[name])})" for name in right_names]

        node_colors = [
            hex_to_rgba(
                SERVICE_META[sc]["color"],
                0.30 if (focused_code is not None and sc != focused_code) else 0.95,
            )
            for sc in left_codes
        ] + ["#94A3B8" if name.startswith("Other ") else "#475569" for name in right_names]

        node_custom = [
            [
                SERVICE_META[sc]["name"],
                fmt_int(svc_totals[sc]),
                (100.0 * float(svc_totals[sc]) / diagram_total) if diagram_total > 0 else 0.0,
            ]
            for sc in left_codes
        ] + [
            [
                name,
                fmt_int(area_totals[name]),
                (100.0 * float(area_totals[name]) / diagram_total) if diagram_total > 0 else 0.0,
            ]
            for name in right_names
        ]

        src_idx_map = {sc: i for i, sc in enumerate(left_codes)}
        tgt_idx_map = {name: len(left_codes) + j for j, name in enumerate(right_names)}

        flow_df["src_ord"] = flow_df["service_code"].map(src_idx_map)
        flow_df["tgt_ord"] = flow_df["target_name"].map(tgt_idx_map)
        flow_df = flow_df.dropna(subset=["src_ord", "tgt_ord"]).sort_values(["src_ord", "tgt_ord"])

        link_sources, link_targets, link_values, link_colors, link_custom = [], [], [], [], []
        for r in flow_df.to_dict("records"):
            trips = float(r["recorded_trips"])
            if trips <= 0:
                continue
            sc = r["service_code"]
            tgt_name = r["target_name"]
            svc_tot = float(svc_totals.get(sc, 0.0))
            area_tot = float(area_totals.get(tgt_name, 0.0))
            pct_svc = (100.0 * trips / svc_tot) if svc_tot > 0 else 0.0
            pct_area = (100.0 * trips / area_tot) if area_tot > 0 else 0.0

            alpha = 0.40 if focused_code is None else (0.75 if sc == focused_code else 0.10)
            link_sources.append(src_idx_map[sc])
            link_targets.append(tgt_idx_map[tgt_name])
            link_values.append(trips)
            link_colors.append(hex_to_rgba(SERVICE_META[sc]["color"], alpha))
            link_custom.append([
                SERVICE_META[sc]["short"],
                tgt_name,
                fmt_int(trips),
                f"{pct_svc:.2f}",
                f"{pct_area:.2f}",
                scope_word,
            ])

        fig_sankey = go.Figure(
            go.Sankey(
                arrangement="snap",
                valueformat=",.0f",
                node={
                    "pad": 16,
                    "thickness": 18,
                    "line": {"color": "rgba(15, 23, 42, 0.18)", "width": 0.6},
                    "label": left_labels + right_labels,
                    "color": node_colors,
                    "customdata": node_custom,
                    "hovertemplate": (
                        "<b>%{customdata[0]}</b><br>"
                        "Mapped Trips: %{customdata[1]}<br>"
                        "Share of Diagram: %{customdata[2]:.2f}%<extra></extra>"
                    ),
                },
                link={
                    "source": link_sources,
                    "target": link_targets,
                    "value": link_values,
                    "color": link_colors,
                    "customdata": link_custom,
                    "hovertemplate": (
                        "<b>%{customdata[0]} → %{customdata[1]}</b><br>"
                        "Trips: %{customdata[2]}<br>"
                        "%{customdata[3]}% of %{customdata[0]}'s %{customdata[5]} mapped trips<br>"
                        "%{customdata[4]}% of %{customdata[1]}'s mapped trips<extra></extra>"
                    ),
                },
            )
        )
        fig_sankey.update_layout(
            height=460,
            margin={"l": 8, "r": 12, "t": 14, "b": 12},
            font={"size": 12, "color": "#1E293B", "family": "sans-serif"},
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
        )
        st.plotly_chart(fig_sankey, width="stretch")

    if fhv_row is not None and float(fhv_row["eligible_rows"]) > 0:
        cov_col = "dropoff_coverage_pct" if ep_name == "Drop-offs" else "pickup_coverage_pct"
        ep_singular = "drop-off" if ep_name == "Drop-offs" else "pickup"
        st.caption(
            f"⚠️ **Standard FHV {ep_singular} coverage:** `{float(fhv_row[cov_col]):.1f}%` of FHV records have a mapped NYC {ep_singular} citywide — unmapped/missing rows are excluded from this flow."
        )

with r3_right:
    st.markdown("#### Origin–Destination (OD) Matrix")
    od_mode = (
        st.segmented_control(
            "OD Mode",
            options=["Trip Counts", "Row Share % (incl. diagonal)"],
            default="Trip Counts",
            selection_mode="single",
            key="p2_od_mode",
            label_visibility="collapsed",
        )
        or "Trip Counts"
    )

    od_df = fetch_geo_borough_od(curr_start, curr_end, active_services)
    od_counts = (
        od_df.pivot(index="origin_borough", columns="dest_borough", values="recorded_trips")
        .reindex(index=NYC_BOROUGHS, columns=NYC_BOROUGHS, fill_value=0)
        .fillna(0)
        .astype(float)
    )
    if od_mode == "Trip Counts":
        z_vals = od_counts.to_numpy()
        z_text = [[fmt_compact(v) for v in row] for row in z_vals]
        hover_t = "Origin: <b>%{y}</b><br>Destination: <b>%{x}</b><br>Complete Pairs (B): %{z:,.0f}<extra></extra>"
        cbar_title = "Trips (B)"
    else:
        od_shares = (
            od_df.pivot(index="origin_borough", columns="dest_borough", values="row_share_pct")
            .reindex(index=NYC_BOROUGHS, columns=NYC_BOROUGHS, fill_value=0.0)
            .fillna(0.0)
            .astype(float)
        )
        z_vals = od_shares.to_numpy()
        z_text = [[f"{v:.1f}%" for v in row] for row in z_vals]
        hover_t = "Origin: <b>%{y}</b><br>Destination: <b>%{x}</b><br>Row Share: %{z:.2f}%<extra></extra>"
        cbar_title = "Row %"

    fig_od = go.Figure(
        go.Heatmap(
            z=z_vals,
            x=NYC_BOROUGHS,
            y=NYC_BOROUGHS,
            text=z_text,
            texttemplate="%{text}",
            textfont={"size": 11},
            colorscale="Blues",
            colorbar={"title": cbar_title, "len": 0.85},
            hovertemplate=hover_t,
        )
    )
    fig_od.update_layout(
        height=300,
        margin={"l": 10, "r": 10, "t": 10, "b": 10},
        xaxis={"title": "Destination Borough", "side": "top"},
        yaxis={"title": "Origin Borough", "autorange": "reversed"},
    )
    st.plotly_chart(fig_od, width="stretch")

    cd1, cd2 = st.columns(2)
    with cd1:
        orig_b = st.selectbox("Drill-down Origin Borough", options=NYC_BOROUGHS, index=0, key="p2_od_orig")
    with cd2:
        dest_b = st.selectbox("Drill-down Destination Borough", options=NYC_BOROUGHS, index=1, key="p2_od_dest")

    corr_df = fetch_corridor_top_zones(curr_start, curr_end, orig_b, dest_b, active_services, limit=10)
    cell_total = float(od_counts.loc[orig_b, dest_b])
    if corr_df.empty:
        st.caption("No complete-pair trips found for this corridor.")
    else:
        corr_display = pd.DataFrame(
            {
                "Origin Zone": corr_df["origin_zone"] + " (" + corr_df["pickup_key"].astype(str) + ")",
                "Destination Zone": corr_df["dest_zone"] + " (" + corr_df["dropoff_key"].astype(str) + ")",
                "Complete Pairs (B)": corr_df["recorded_trips"].map(fmt_int),
                "Cell Share %": (
                    (100.0 * corr_df["recorded_trips"].astype(float) / cell_total).map(lambda v: f"{v:.2f}%")
                    if cell_total > 0
                    else "0.00%"
                ),
            }
        )
        st.dataframe(corr_display, hide_index=True, width="stretch", height=210)

st.markdown("---")


# ---------------------------------------------------------------------------
# Row 4 — Airport Activity Strip + Math Reconciliation & Audit Table
# ---------------------------------------------------------------------------
st.markdown("#### Airport Activity Strip")
air_df = fetch_airport_activity(curr_start, curr_end, sql_ep, active_services)
air_counts = air_df.set_index("location_key")["recorded_trips"].to_dict() if not air_df.empty else {}

a1, a2, a3 = st.columns(3)
with a1:
    jfk = float(air_counts.get(132, 0.0))
    st.metric("JFK Airport (Zone 132 · Queens)", fmt_compact(jfk), f"{endpoint} • {fmt_compact(jfk / cal_days)}/day", delta_color="off")
with a2:
    lga = float(air_counts.get(138, 0.0))
    st.metric("LaGuardia / LGA (Zone 138 · Queens)", fmt_compact(lga), f"{endpoint} • {fmt_compact(lga / cal_days)}/day", delta_color="off")
with a3:
    ewr = float(air_counts.get(1, 0.0))
    st.metric("Newark / EWR (Zone 1 · Outside NYC)", fmt_compact(ewr), f"{endpoint} • Excluded from NYC shares & net flow", delta_color="off")

st.caption("ℹ️ **JFK (132)** and **LGA (138)** are inside Queens (`is_nyc = True`). **EWR (1)** is in New Jersey (`is_nyc = False`) so it is shown here for context and excluded from NYC-only maps, shares, and net flow.")

with st.expander("🔍 Page 2 Live Math Reconciliation & `gold.geo_coverage` Audit", expanded=False):
    boro_act_all = fetch_geo_endpoint_activity(curr_start, curr_end, sql_ep, "borough", None, active_services)
    zone_act_all = fetch_geo_endpoint_activity(curr_start, curr_end, sql_ep, "zone", None, active_services)
    boro_bal_all = fetch_geo_balance(curr_start, curr_end, "borough", None, active_services)

    active_cov = coverage_df[
        (coverage_df["month_start"] >= curr_start)
        & (coverage_df["month_start"] <= curr_end)
        & (coverage_df["service_code"].isin(active_services))
    ]
    cov_sum_parts = int(
        active_cov["both_valid_rows"].sum()
        + active_cov["pickup_only_rows"].sum()
        + active_cov["dropoff_only_rows"].sum()
        + active_cov["neither_valid_rows"].sum()
    )
    elig_total = int(all_sum["eligible_rows"])
    b_total = int(all_sum["nyc_pairs"])
    inter_plus_intra = int(all_sum["inter_borough_trips"] + all_sum["intra_borough_trips"])
    od_total = int(round(od_counts.to_numpy().sum()))
    net_sum = int(boro_bal_all["net_flow"].sum())
    boro_share_err = abs(float(boro_act_all["geo_share_pct"].sum()) - 100.0)
    zone_share_err = abs(float(zone_act_all["geo_share_pct"].sum()) - 100.0)
    unmapped_total = int(active_cov["unmapped_pickup_rows"].sum() + active_cov["unmapped_dropoff_rows"].sum())

    checks = [
        ("4-way partition == Eligible (N)", cov_sum_parts == elig_total, f"{cov_sum_parts:,} vs {elig_total:,}"),
        ("Sum of 5 Borough Net Flows == 0", net_sum == 0, f"{net_sum:,}"),
        ("Inter + Intra Borough == Pairs (B)", inter_plus_intra == b_total, f"{inter_plus_intra:,} vs {b_total:,}"),
        ("OD Matrix Total == Pairs (B)", od_total == b_total, f"{od_total:,} vs {b_total:,}"),
        ("Borough Geo Shares Sum == 100%", boro_share_err < 1e-6, f"drift={boro_share_err:.2e}"),
        ("All-Zone Geo Shares Sum == 100%", zone_share_err < 1e-6, f"drift={zone_share_err:.2e}"),
        ("Unmapped Location IDs (-2)", unmapped_total == 0, f"{unmapped_total:,} rows"),
    ]
    st.dataframe(
        pd.DataFrame([{"Check": c, "Status": "PASS" if ok else "FAIL", "Detail": d} for c, ok, d in checks]),
        hide_index=True,
        width="stretch",
    )
    st.markdown("**Monthly Audit Log (`gold.geo_coverage`)**")
    st.dataframe(coverage_df, hide_index=True, width="stretch", height=260)
