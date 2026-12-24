"""
Standalone Streamlit prototype for Page 2: NYC Geographical Landscape.

Lives strictly inside sandbox/ (alongside mock_page1_market_landscape.py and
sandbox/assets/) so it can be edited or deleted anytime without touching any
Bronze, Silver, Gold, Airflow, or PostgreSQL files.
"""

from __future__ import annotations

import calendar
import datetime as dt
import json
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st


# ---------------------------------------------------------------------------
# Page Configuration & Styling
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="NYC Geographical Landscape (Mock Prototype)",
    page_icon="🗺️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

st.markdown(
    """
    <style>
      .block-container {
        padding-top: 1.25rem;
        padding-bottom: 2rem;
        max-width: 1460px;
      }
      .context-banner {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.65rem;
        padding: 0.70rem 1.0rem;
        border-radius: 10px;
        border: 1px solid rgba(148, 163, 184, 0.35);
        background: rgba(248, 250, 252, 0.85);
        margin: 0.35rem 0 0.9rem 0;
        font-size: 0.88rem;
      }
      @media (prefers-color-scheme: dark) {
        .context-banner {
          background: rgba(30, 41, 59, 0.65);
          border-color: rgba(100, 116, 139, 0.45);
        }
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
      .badge-mock { background: #E0E7FF; color: #3730A3; }
      .badge-complete { background: #DCFCE7; color: #166534; }
      .badge-ytd { background: #FEF3C7; color: #92400E; }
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
ZONE_CSV_PATH = ASSETS_DIR / "taxi_zone_lookup.csv"
GEOJSON_PATH = ASSETS_DIR / "nyc_taxi_zones.geojson"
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
ALL_SERVICE_CODES = ["HVFHV", "YELLOW", "FHV", "GREEN"]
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

# Detect Plotly choropleth API (>= 5.24 uses MapLibre choropleth_map)
_PLOTLY_TUPLE = tuple(int(p) for p in px.__version__.split(".")[:2] if p.isdigit()) if hasattr(px, "__version__") else (6, 0)
USE_CHOROPLETH_MAP = hasattr(px, "choropleth_map")


# ---------------------------------------------------------------------------
# Reference Assets: dim_location & NYC-Only GeoJSON
# ---------------------------------------------------------------------------
def _extract_bbox(geometry: dict) -> tuple[float, float, float, float]:
    """Extract (min_lon, max_lon, min_lat, max_lat) from Polygon/MultiPolygon without shapely."""
    lons, lats = [], []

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
    """Distance-based vertex decimation so SVG boundary overlays stay fast and crisp."""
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


def _geom_to_border_lines(geom: dict, min_dist: float = 0.00035) -> tuple[list[float | None], list[float | None]]:
    """Flatten Polygon/MultiPolygon exterior rings into None-separated Scattergeo line arrays."""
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
def load_dim_location_and_geojson() -> tuple[pd.DataFrame, dict, dict, dict, dict[str, dict], dict[str, tuple[list, list]]]:
    zones_raw = pd.read_csv(ZONE_CSV_PATH)
    zones_raw["LocationID"] = zones_raw["LocationID"].astype(int)
    zones_raw["Borough"] = zones_raw["Borough"].fillna("Outside NYC")
    zones_raw["Zone"] = zones_raw["Zone"].fillna("Unknown")

    dim_rows = []
    for r in zones_raw.itertuples(index=False):
        lid = int(r.LocationID)
        boro = str(r.Borough)
        is_nyc = boro in NYC_BOROUGHS
        dim_rows.append(
            {
                "location_key": lid,
                "borough": boro,
                "zone_name": str(r.Zone),
                "service_zone": str(r.service_zone) if pd.notna(r.service_zone) else "N/A",
                "is_nyc": is_nyc,
            }
        )
    # Add synthetic MISSING (-1) key for null FHV pickups/drop-offs
    dim_rows.append(
        {
            "location_key": -1,
            "borough": "Missing",
            "zone_name": "Missing Location",
            "service_zone": "N/A",
            "is_nyc": False,
        }
    )
    dim_loc = pd.DataFrame(dim_rows)
    nyc_ids = set(dim_loc[dim_loc["is_nyc"]]["location_key"].tolist())

    with open(GEOJSON_PATH, "r", encoding="utf-8") as f:
        gj_raw = json.load(f)

    # Merge split GeoJSON features sharing the same integer locationid (e.g. zones 56, 103)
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
        if lid not in nyc_ids:
            # Exclude EWR (1), 264, 265 from NYC choropleth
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

    nyc_features = [merged_by_id[k] for k in sorted(merged_by_id)]

    # Official 5-borough polygons (decimated for crisp fast SVG borders & fills)
    with open(BOROUGHS_GEOJSON_PATH, "r", encoding="utf-8") as f:
        boros_raw = json.load(f)
    borough_features = []
    borough_borders: dict[str, tuple[list[float | None], list[float | None]]] = {}
    for feat in boros_raw.get("features", []):
        bname = str(feat.get("properties", {}).get("boroname", ""))
        simp_geom = _simplify_geometry(feat["geometry"], min_dist=0.0003)
        borough_features.append(
            {
                "type": "Feature",
                "id": bname,
                "properties": {"boroname": bname},
                "geometry": simp_geom,
            }
        )
        borough_borders[bname] = _geom_to_border_lines(feat["geometry"], min_dist=0.00035)
    boroughs_geojson = {"type": "FeatureCollection", "features": borough_features}

    # Surrounding NY / NJ / CT counties for neutral grey land context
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
        # Ensure narrow boroughs (e.g. Manhattan) fill the Mercator map frame instead of tall thin strips.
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
        "All NYC": summarize_view(all_bounds, 9.75, pad_lon_frac=0.22, pad_lat_frac=0.20, min_pad_lon=0.10, min_pad_lat=0.07)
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
            map_views[b] = summarize_view(borough_bounds[b], zoom_map[b], pad_lon_frac=0.30, pad_lat_frac=0.26)

    nyc_geojson = {"type": "FeatureCollection", "features": nyc_features}
    return dim_loc, nyc_geojson, boroughs_geojson, surrounding_geojson, map_views, borough_borders


# ---------------------------------------------------------------------------
# Fast Sparse Mock OD Generator (fact_geo_monthly)
# ~150k-230k rows across 46 months (2023-01 .. 2026-10)
# ---------------------------------------------------------------------------
@st.cache_data
def generate_mock_fact_geo_monthly(seed: int = 42, _dim_loc: pd.DataFrame | None = None) -> pd.DataFrame:
    dim_loc = _dim_loc if _dim_loc is not None else load_dim_location_and_geojson()[0]
    rng = np.random.default_rng(seed)

    nyc_df = dim_loc[dim_loc["is_nyc"]].copy()
    boro_zones: dict[str, list[int]] = {
        b: sorted(nyc_df[nyc_df["borough"] == b]["location_key"].tolist())
        for b in NYC_BOROUGHS
    }
    all_nyc_zones = sorted(nyc_df["location_key"].tolist())
    zone_to_boro = dim_loc.set_index("location_key")["borough"].to_dict()

    # Realistic zone weights (hotspots highlighted clearly)
    zone_weight: dict[int, float] = {}
    for _, r in nyc_df.iterrows():
        lid = int(r["location_key"])
        zname = str(r["zone_name"]).lower()
        boro = str(r["borough"])
        w = 1.0
        if boro == "Manhattan":
            w = 2.6
            if any(k in zname for k in ["midtown", "upper east", "chelsea", "times sq", "penn", "east village", "financial"]):
                w = 6.2
        elif boro == "Brooklyn":
            w = 1.7
            if any(k in zname for k in ["williamsburg", "downtown brooklyn", "crown heights", "park slope", "bedford"]):
                w = 4.6
        elif boro == "Queens":
            w = 1.4
            if lid == 132:  # JFK
                w = 10.5
            elif lid == 138:  # LGA
                w = 9.2
            elif any(k in zname for k in ["astoria", "long island city", "flushing", "jackson heights"]):
                w = 3.8
        elif boro == "Bronx":
            w = 1.2
            if any(k in zname for k in ["mott haven", "concourse", "melrose", "fordham"]):
                w = 3.2
        elif boro == "Staten Island":
            w = 0.7
            if lid == 221:  # Stapleton (strong FHV reporting!)
                w = 5.5
        zone_weight[lid] = w

    # Asymmetric target borough OD probability matrix (rows=origin, cols=dest)
    # Produces real NYC complete-pair Net Flow signs:
    # Brooklyn (+), Bronx (+), Staten Island (small +), Queens (small -), Manhattan (-)
    base_boro_od = np.array(
        [
            # Dest:   MN     BK     QN     BX     SI
            [0.370, 0.042, 0.036, 0.022, 0.002],  # Origin MN
            [0.034, 0.165, 0.020, 0.004, 0.002],  # Origin BK
            [0.033, 0.019, 0.125, 0.006, 0.001],  # Origin QN
            [0.018, 0.003, 0.005, 0.072, 0.0005], # Origin BX
            [0.0012, 0.0018, 0.0006, 0.0002, 0.0175], # Origin SI
        ]
    )
    base_boro_od = base_boro_od / base_boro_od.sum()

    # Build a fixed sparse OD skeleton covering ALL 262 NYC zones as both PU and DO
    def build_skeleton_pairs(rng_local: np.random.Generator) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        pair_weights: dict[tuple[int, int], float] = {}

        def add_pair(p: int, d: int, w: float):
            pair_weights[(p, d)] = pair_weights.get((p, d), 0.0) + w

        # 1. Guarantee every NYC zone gets intra-borough OD pairs
        for b in NYC_BOROUGHS:
            zs = boro_zones[b]
            ws = np.array([zone_weight[z] for z in zs])
            probs = ws / ws.sum()
            for z in zs:
                # 3 destinations per origin inside same borough
                dests = rng_local.choice(zs, size=min(3, len(zs)), replace=False, p=probs)
                for d in dests:
                    add_pair(z, int(d), 1.0)

        # 2. Add representative cross-borough corridors (all 20 off-diagonal borough pairs)
        for bi, ob in enumerate(NYC_BOROUGHS):
            ozs = boro_zones[ob]
            ows = np.array([zone_weight[z] for z in ozs])
            oprobs = ows / ows.sum()
            for bj, db in enumerate(NYC_BOROUGHS):
                if bi == bj:
                    continue
                dzs = boro_zones[db]
                dws = np.array([zone_weight[z] for z in dzs])
                dprobs = dws / dws.sum()
                n_corr = 22 if (ob in ("Manhattan", "Brooklyn", "Queens") and db in ("Manhattan", "Brooklyn", "Queens")) else 10
                osel = rng_local.choice(ozs, size=n_corr, replace=True, p=oprobs)
                dsel = rng_local.choice(dzs, size=n_corr, replace=True, p=dprobs)
                for o, d in zip(osel, dsel):
                    add_pair(int(o), int(d), 1.0)

        # Group pairs by (origin_boro, dest_boro) and normalize to match base_boro_od EXACTLY
        cell_pairs: dict[tuple[int, int], list[tuple[int, int, float]]] = {
            (i, j): [] for i in range(5) for j in range(5)
        }
        b_idx = {b: i for i, b in enumerate(NYC_BOROUGHS)}
        for (p, d) in pair_weights:
            i, j = b_idx[zone_to_boro[p]], b_idx[zone_to_boro[d]]
            w = zone_weight[p] * (zone_weight[d] ** 0.75)
            cell_pairs[(i, j)].append((p, d, w))

        final_p, final_d, final_w = [], [], []
        for (i, j), plist in cell_pairs.items():
            target_mass = base_boro_od[i, j]
            raw_sum = sum(x[2] for x in plist)
            scale = target_mass / raw_sum
            for p, d, w in plist:
                final_p.append(p)
                final_d.append(d)
                final_w.append(w * scale)

        return (
            np.array(final_p, dtype="int32"),
            np.array(final_d, dtype="int32"),
            np.array(final_w, dtype="float64"),
        )

    sk_pu, sk_do, sk_w = build_skeleton_pairs(rng)

    # Extra special-key edges (EWR=1, Unknown=264, Outside NYC=265)
    top_mn = [161, 237, 236, 186, 162, 230, 142, 79]
    top_air_pu = np.array(top_mn + [132, 138, 221, 17, 255], dtype="int32")
    top_air_do = np.array(top_mn + [132, 138, 221, 17, 255], dtype="int32")

    # Service monthly base volumes, annual growth rates & seasonality
    months = pd.date_range("2023-01-01", "2026-10-01", freq="MS")
    season_vec = {
        1: 0.93, 2: 0.95, 3: 1.00, 4: 1.01, 5: 1.03, 6: 1.00,
        7: 0.96, 8: 0.97, 9: 1.02, 10: 1.06, 11: 1.04, 12: 1.09,
    }
    svc_specs = [
        # (code, monthly_base_2023, annual_growth, complete_pair_share, ewr_share, unk_out_share)
        ("HVFHV", 18_800_000.0, 0.032, 0.958, 0.011, 0.031),
        ("YELLOW", 3_150_000.0, 0.055, 0.985, 0.004, 0.011),
        ("FHV", 1_480_000.0, 0.045, 0.145, 0.004, 0.010),  # ~80% missing pickups!
        ("GREEN", 54_000.0, -0.045, 0.982, 0.003, 0.015),
    ]

    # Build service-specific weights over NYC skeleton
    svc_nyc_w = {}
    for code, *_ in svc_specs:
        w = sk_w.copy()
        for idx, (p, d) in enumerate(zip(sk_pu, sk_do)):
            pb, db = zone_to_boro[int(p)], zone_to_boro[int(d)]
            if code == "YELLOW":
                mult = 3.2 if (pb == "Manhattan" and db == "Manhattan") else (1.8 if (p in (132, 138) or d in (132, 138)) else 0.18)
                w[idx] *= mult
            elif code == "GREEN":
                mult = 3.0 if pb in ("Brooklyn", "Queens", "Bronx") else (0.12 if pb == "Manhattan" else 0.05)
                w[idx] *= mult
            elif code == "FHV":
                # Stapleton (221) & SI heavily served by Standard FHV
                if p == 221 or d == 221:
                    w[idx] *= 9.0
                elif pb == "Staten Island" or db == "Staten Island":
                    w[idx] *= 3.8
        svc_nyc_w[code] = w / w.sum()

    # Pre-select FHV pickup-missing (-1 -> valid NYC dropoff) rows across all 262 NYC zones
    fhv_miss_do = np.array(all_nyc_zones, dtype="int32")
    fhv_miss_w_raw = np.array(
        [
            zone_weight[z] * (0.25 if z == 221 else (0.45 if zone_to_boro[z] == "Staten Island" else 1.25))
            for z in fhv_miss_do
        ],
        dtype="float64",
    )
    fhv_miss_w = fhv_miss_w_raw / fhv_miss_w_raw.sum()

    # Pre-select ~200 Stapleton/SI FHV reporting pairs so toggling FHV visibly moves Stapleton's rank!
    si_mask = np.isin(sk_pu, boro_zones["Staten Island"])
    fhv_si_pu = sk_pu[si_mask]
    fhv_si_do = sk_do[si_mask]
    fhv_si_w = svc_nyc_w["FHV"][si_mask]
    fhv_si_w = fhv_si_w / fhv_si_w.sum()

    all_frames = []
    for m_start in months:
        yrs = (m_start - months[0]).days / 365.25
        sm = season_vec[m_start.month]
        m_noise = float(rng.normal(1.0, 0.015))

        for code, base_vol, growth, pair_share, ewr_share, unk_out_share in svc_specs:
            total_m = base_vol * ((1.0 + growth) ** yrs) * sm * m_noise

            if code == "FHV":
                # Keep ~14.5% complete NYC pairs, ~12% SI-heavy reported pickups,
                # ~70% missing pickup (-1 -> NYC dropoff), ~2.1% neither/missing, ~1.4% EWR/265
                nyc_total = total_m * pair_share * 0.72
                si_boost = total_m * 0.048  # Staten Island (esp. Stapleton 221) reports ~95% pickups!
                miss_pu_total = total_m * 0.790
                neither_total = total_m * 0.013
                ewr_total = total_m * ewr_share

                p_nyc = np.round(nyc_total * svc_nyc_w[code]).astype("int64")
                p_si = np.round(si_boost * fhv_si_w).astype("int64")
                p_miss = np.round(miss_pu_total * fhv_miss_w).astype("int64")

                pu_arr = np.concatenate([sk_pu, fhv_si_pu, np.full(len(fhv_miss_do), -1, dtype="int32"), np.array([-1, 265, 221, 132, 1], dtype="int32")])
                do_arr = np.concatenate([sk_do, fhv_si_do, fhv_miss_do, np.array([-1, -1, 1, 1, 132], dtype="int32")])
                tr_arr = np.concatenate([
                    p_nyc,
                    p_si,
                    p_miss,
                    np.array([
                        round(neither_total * 0.7),
                        round(neither_total * 0.3),
                        round(ewr_total * 0.2),
                        round(ewr_total * 0.4),
                        round(ewr_total * 0.4),
                    ], dtype="int64"),
                ])
            else:
                nyc_total = total_m * pair_share
                ewr_total = total_m * ewr_share
                unk_total = total_m * unk_out_share

                p_nyc = np.round(nyc_total * svc_nyc_w[code]).astype("int64")
                n_air = len(top_air_pu)
                p_to_ewr = np.round((ewr_total * 0.75) * np.ones(n_air) / n_air).astype("int64")
                p_from_ewr = np.round((ewr_total * 0.25) * np.ones(n_air) / n_air).astype("int64")
                p_to_265 = np.round((unk_total * 0.72) * np.ones(n_air) / n_air).astype("int64")
                p_264 = np.array([round(unk_total * 0.14), round(unk_total * 0.14)], dtype="int64")

                pu_arr = np.concatenate([
                    sk_pu,
                    top_air_pu,
                    np.full(n_air, 1, dtype="int32"),
                    top_air_pu,
                    np.array([264, 265], dtype="int32"),
                ])
                do_arr = np.concatenate([
                    sk_do,
                    np.full(n_air, 1, dtype="int32"),
                    top_air_do,
                    np.full(n_air, 265, dtype="int32"),
                    np.array([264, 264], dtype="int32"),
                ])
                tr_arr = np.concatenate([p_nyc, p_to_ewr, p_from_ewr, p_to_265, p_264])

            nz = tr_arr > 0
            all_frames.append(
                pd.DataFrame(
                    {
                        "month_start": m_start,
                        "service_code": code,
                        "pickup_key": pu_arr[nz],
                        "dropoff_key": do_arr[nz],
                        "recorded_trips": tr_arr[nz],
                    }
                )
            )

    fact = pd.concat(all_frames, ignore_index=True)
    # Collapse any duplicate (month_start, service_code, pickup_key, dropoff_key) keys
    fact = (
        fact.groupby(["month_start", "service_code", "pickup_key", "dropoff_key"], as_index=False)["recorded_trips"]
        .sum()
    )
    return fact


# ---------------------------------------------------------------------------
# Formatting & Calendar Helpers
# ---------------------------------------------------------------------------
def fmt_compact(val: float | int | None, signed: bool = False) -> str:
    if val is None or pd.isna(val):
        return "N/A"
    sign = "+" if signed and val > 0 else ("-" if val < 0 else "")
    av = abs(float(val))
    if av >= 1e9:
        return f"{sign}{av / 1e9:.2f}B"
    if av >= 1e6:
        return f"{sign}{av / 1e6:.2f}M"
    if av >= 1e3:
        return f"{sign}{av / 1e3:.1f}K"
    return f"{sign}{av:,.0f}"


def fmt_int(val: float | int | None) -> str:
    if val is None or pd.isna(val):
        return "N/A"
    return f"{int(round(float(val))):,}"


def fmt_pct(val: float | None, signed: bool = False, suffix: str = "%") -> str:
    if val is None or pd.isna(val):
        return "N/A"
    prefix = "+" if signed and val > 0 else ""
    return f"{prefix}{float(val):.2f}{suffix}"


def hex_to_rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    r, g, b = int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)
    return f"rgba({r}, {g}, {b}, {alpha:.2f})"


def cal_days_for_months(start_ms: pd.Timestamp, end_ms: pd.Timestamp) -> int:
    end_day = end_ms + pd.DateOffset(months=1) - pd.Timedelta(days=1)
    return int((end_day - start_ms).days) + 1


def month_start_ts(year: int, month: int) -> pd.Timestamp:
    return pd.Timestamp(year, month, 1)


def enrich_slice(fact_df: pd.DataFrame, dim_loc: pd.DataFrame, start_ms: pd.Timestamp, end_ms: pd.Timestamp, services: list[str]) -> dict:
    """Filter fact_geo_monthly to [start_ms, end_ms] & services and compute exact 3-population totals."""
    sub = fact_df[
        (fact_df["month_start"] >= start_ms)
        & (fact_df["month_start"] <= end_ms)
        & (fact_df["service_code"].isin(services))
    ].copy()

    loc_map_boro = dim_loc.set_index("location_key")["borough"].to_dict()
    loc_map_nyc = dim_loc.set_index("location_key")["is_nyc"].to_dict()

    sub["pu_is_nyc"] = sub["pickup_key"].map(loc_map_nyc).fillna(False)
    sub["do_is_nyc"] = sub["dropoff_key"].map(loc_map_nyc).fillna(False)
    sub["pu_borough"] = sub["pickup_key"].map(loc_map_boro).fillna("Missing")
    sub["do_borough"] = sub["dropoff_key"].map(loc_map_boro).fillna("Missing")

    N = float(sub["recorded_trips"].sum())
    both = sub[sub["pu_is_nyc"] & sub["do_is_nyc"]]
    pu_only = sub[sub["pu_is_nyc"] & ~sub["do_is_nyc"]]
    do_only = sub[~sub["pu_is_nyc"] & sub["do_is_nyc"]]
    neither = sub[~sub["pu_is_nyc"] & ~sub["do_is_nyc"]]

    both_v = float(both["recorded_trips"].sum())
    pu_only_v = float(pu_only["recorded_trips"].sum())
    do_only_v = float(do_only["recorded_trips"].sum())
    neither_v = float(neither["recorded_trips"].sum())

    P = both_v + pu_only_v
    D = both_v + do_only_v
    B = both_v

    inter_boro = float(both[both["pu_borough"] != both["do_borough"]]["recorded_trips"].sum())
    intra_boro = float(both[both["pu_borough"] == both["do_borough"]]["recorded_trips"].sum())

    # Standard FHV-specific coverage
    fhv_sub = sub[sub["service_code"] == "FHV"]
    fhv_N = float(fhv_sub["recorded_trips"].sum())
    fhv_P = float(fhv_sub[fhv_sub["pu_is_nyc"]]["recorded_trips"].sum())
    fhv_B = float(fhv_sub[fhv_sub["pu_is_nyc"] & fhv_sub["do_is_nyc"]]["recorded_trips"].sum())

    cal_days = cal_days_for_months(start_ms, end_ms)

    return {
        "df": sub,
        "both_df": both,
        "start_ms": start_ms,
        "end_ms": end_ms,
        "end_date": end_ms + pd.DateOffset(months=1) - pd.Timedelta(days=1),
        "calendar_days": cal_days,
        "N": N,
        "P": P,
        "D": D,
        "B": B,
        "both_valid": both_v,
        "pickup_only": pu_only_v,
        "dropoff_only": do_only_v,
        "neither_valid": neither_v,
        "inter_boro": inter_boro,
        "intra_boro": intra_boro,
        "fhv_N": fhv_N,
        "fhv_P": fhv_P,
        "fhv_B": fhv_B,
    }


def compute_geo_metrics(sl: dict, level: str, endpoint: str, scope_borough: str, dim_loc: pd.DataFrame) -> tuple[pd.DataFrame, float]:
    """
    Compute per-entity (5 boroughs or NYC taxi zones) counts, avg daily, geo share %,
    and complete-pair Net Flow (incoming_B - outgoing_B).
    Returns (metrics_df, parent_denominator).
    """
    df = sl["df"]
    both = sl["both_df"]
    cal_days = sl["calendar_days"]
    nyc_zones_df = dim_loc[dim_loc["is_nyc"]].copy()

    if level == "Boroughs":
        entities = pd.DataFrame({"entity_id": NYC_BOROUGHS, "label": NYC_BOROUGHS, "borough": NYC_BOROUGHS})
        pu_col, do_col = "pu_borough", "do_borough"
        pu_trips = df[df["pu_is_nyc"]].groupby(pu_col)["recorded_trips"].sum()
        do_trips = df[df["do_is_nyc"]].groupby(do_col)["recorded_trips"].sum()
        in_b = both.groupby(do_col)["recorded_trips"].sum()
        out_b = both.groupby(pu_col)["recorded_trips"].sum()
    else:
        if scope_borough != "All NYC":
            nyc_zones_df = nyc_zones_df[nyc_zones_df["borough"] == scope_borough]
        entities = pd.DataFrame(
            {
                "entity_id": nyc_zones_df["location_key"].astype(int),
                "label": nyc_zones_df["zone_name"] + " (" + nyc_zones_df["location_key"].astype(str) + ")",
                "zone_name": nyc_zones_df["zone_name"],
                "borough": nyc_zones_df["borough"],
            }
        )
        pu_trips = df[df["pu_is_nyc"]].groupby("pickup_key")["recorded_trips"].sum()
        do_trips = df[df["do_is_nyc"]].groupby("dropoff_key")["recorded_trips"].sum()
        in_b = both.groupby("dropoff_key")["recorded_trips"].sum()
        out_b = both.groupby("pickup_key")["recorded_trips"].sum()

    entities["pickups"] = entities["entity_id"].map(pu_trips).fillna(0.0).astype(float)
    entities["dropoffs"] = entities["entity_id"].map(do_trips).fillna(0.0).astype(float)
    entities["in_b"] = entities["entity_id"].map(in_b).fillna(0.0).astype(float)
    entities["out_b"] = entities["entity_id"].map(out_b).fillna(0.0).astype(float)
    entities["net_flow"] = entities["in_b"] - entities["out_b"]

    active_col = "pickups" if endpoint == "Pickups" else "dropoffs"
    entities["total_trips"] = entities[active_col]
    entities["avg_daily"] = entities["total_trips"] / cal_days if cal_days > 0 else 0.0

    # Full parent denominator (All NYC or selected borough — NEVER Top 15!)
    parent_denom = float(entities["total_trips"].sum())
    entities["geo_share_pct"] = (
        100.0 * entities["total_trips"] / parent_denom if parent_denom > 0 else 0.0
    )
    return entities, parent_denom


# ---------------------------------------------------------------------------
# Load Assets & Mock Data
# ---------------------------------------------------------------------------
dim_loc, nyc_geojson, boroughs_geojson, surrounding_geojson, map_views, borough_borders = load_dim_location_and_geojson()
fact_geo = generate_mock_fact_geo_monthly(seed=42, _dim_loc=dim_loc)

all_months_df = pd.DataFrame({"month_start": sorted(fact_geo["month_start"].unique())})
all_months_df["year"] = all_months_df["month_start"].dt.year
all_months_df["month"] = all_months_df["month_start"].dt.month
avail_years = sorted(all_months_df["year"].unique().tolist())
full_years = [y for y in avail_years if len(all_months_df[all_months_df["year"] == y]) == 12]

q_recs = []
for y, grp in all_months_df.groupby("year"):
    m_set = set(grp["month"].tolist())
    for q in (1, 2, 3, 4):
        if {q * 3 - 2, q * 3 - 1, q * 3}.issubset(m_set):
            q_recs.append({"year": int(y), "quarter": q})
complete_quarters_df = pd.DataFrame(q_recs)

# Sidebar info & map renderer toggle
with st.sidebar:
    st.markdown("### Page 2 Prototype")
    map_renderer = st.radio(
        "Map Renderer",
        options=["SVG Choropleth (No WebGL)", "Tile Map (MapLibre / WebGL)"],
        index=0,
        help="SVG Choropleth works everywhere (including VMware & sandboxed browsers without WebGL). Switch to Tile Map only on a browser with hardware WebGL.",
    )
    st.info(
        f"**Mock OD Fact Table:** `{len(fact_geo):,}` rows\n\n"
        f"**Months:** `2023-01` → `2026-10` (`{len(all_months_df)}` mo)\n\n"
        f"**GeoJSON:** `{len(nyc_geojson['features'])}` unique NYC zone polygons\n\n"
        f"**Active Renderer:** `{map_renderer}`"
    )
    st.caption("Delete `sandbox/` anytime without affecting any main project files.")


# ---------------------------------------------------------------------------
# Title & Global Top Filter Bar (ONLY page-wide filters!)
# ---------------------------------------------------------------------------
st.markdown("## 🗺️ NYC Geographical Landscape")

# Handle Borough Scope -> auto-switch Map Level to Taxi Zones cleanly
if "prev_boro_scope" not in st.session_state:
    st.session_state["prev_boro_scope"] = "All NYC"
if "p2_map_level" not in st.session_state:
    st.session_state["p2_map_level"] = "Boroughs"

# Global Row — Time & Population Scope (controls KPIs, Map, Bars, Service Mix, OD Matrix, Airports)
ra1, ra2, ra3 = st.columns([1.9, 2.7, 2.2])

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
active_services = ALL_SERVICE_CODES if fhv_toggle == "All 4 Services" else ["HVFHV", "YELLOW", "GREEN"]

# Cascading Period Pickers inside ra2
is_partial_ytd = False
curr_start_ms = all_months_df["month_start"].min()
curr_end_ms = all_months_df["month_start"].max()
base_start_ms: pd.Timestamp | None = None
base_end_ms: pd.Timestamp | None = None
period_label = ""
baseline_label = "None available"

with ra2:
    if time_view == "All Time":
        curr_start_ms = all_months_df["month_start"].min()
        curr_end_ms = all_months_df["month_start"].max()
        period_label = f"All Time ({curr_start_ms.strftime('%b %Y')}–{curr_end_ms.strftime('%b %Y')})"
        if len(full_years) >= 2:
            y0, y1 = full_years[0], full_years[-1]
            comp_cur_start_ms, comp_cur_end_ms = month_start_ts(y1, 1), month_start_ts(y1, 12)
            base_start_ms, base_end_ms = month_start_ts(y0, 1), month_start_ts(y0, 12)
            baseline_label = f"{y0} vs {y1} (Growth %)"
        else:
            comp_cur_start_ms, comp_cur_end_ms = curr_start_ms, curr_end_ms

    elif time_view == "Yearly":
        def fmt_y(y: int) -> str:
            if y in full_years:
                return str(y)
            ms = all_months_df[all_months_df["year"] == y]["month"].sort_values().tolist()
            return f"{y} (YTD: {MONTH_NAMES[ms[0]]}–{MONTH_NAMES[ms[-1]]})"

        default_y = full_years[-1] if full_years else avail_years[-1]
        sel_y = st.selectbox("Year", options=avail_years, index=avail_years.index(default_y), format_func=fmt_y, key="p2_year")
        y_ms = all_months_df[all_months_df["year"] == sel_y]["month"].sort_values().tolist()
        if sel_y in full_years:
            curr_start_ms, curr_end_ms = month_start_ts(sel_y, 1), month_start_ts(sel_y, 12)
            period_label = str(sel_y)
            if (sel_y - 1) in full_years:
                base_start_ms, base_end_ms = month_start_ts(sel_y - 1, 1), month_start_ts(sel_y - 1, 12)
                baseline_label = str(sel_y - 1)
        else:
            is_partial_ytd = True
            m_min, m_max = int(y_ms[0]), int(y_ms[-1])
            curr_start_ms, curr_end_ms = month_start_ts(sel_y, m_min), month_start_ts(sel_y, m_max)
            span_txt = f"{MONTH_NAMES[m_min]}–{MONTH_NAMES[m_max]}"
            period_label = f"{sel_y} (YTD: {span_txt})"
            if (sel_y - 1) in avail_years:
                base_start_ms, base_end_ms = month_start_ts(sel_y - 1, m_min), month_start_ts(sel_y - 1, m_max)
                baseline_label = f"{sel_y - 1} (YTD: {span_txt})"
        comp_cur_start_ms, comp_cur_end_ms = curr_start_ms, curr_end_ms

    elif time_view == "Quarterly":
        q_years = sorted(complete_quarters_df["year"].unique().tolist())
        q1, q2, q3 = st.columns([0.9, 0.8, 1.5])
        with q1:
            sel_y = st.selectbox("Year", options=q_years, index=len(q_years) - 1, key="p2_q_year")
        avail_q = sorted(complete_quarters_df[complete_quarters_df["year"] == sel_y]["quarter"].tolist())
        with q2:
            sel_q = st.selectbox("Quarter", options=avail_q, index=len(avail_q) - 1, format_func=lambda q: f"Q{q}", key="p2_q_num")
        with q3:
            q_comp = st.segmented_control("vs.", options=["YoY", "QoQ"], default="YoY", key="p2_q_comp") or "YoY"
        curr_start_ms = month_start_ts(sel_y, (sel_q - 1) * 3 + 1)
        curr_end_ms = month_start_ts(sel_y, (sel_q - 1) * 3 + 3)
        period_label = f"{sel_y}-Q{sel_q}"
        by, bq = (sel_y - 1, sel_q) if q_comp == "YoY" else ((sel_y - 1, 4) if sel_q == 1 else (sel_y, sel_q - 1))
        if ((complete_quarters_df["year"] == by) & (complete_quarters_df["quarter"] == bq)).any():
            base_start_ms = month_start_ts(by, (bq - 1) * 3 + 1)
            base_end_ms = month_start_ts(by, (bq - 1) * 3 + 3)
            baseline_label = f"{by}-Q{bq} ({q_comp})"
        comp_cur_start_ms, comp_cur_end_ms = curr_start_ms, curr_end_ms

    else:  # Monthly
        m1, m2, m3 = st.columns([0.9, 0.85, 1.45])
        with m1:
            sel_y = st.selectbox("Year", options=avail_years, index=len(avail_years) - 1, key="p2_m_year")
        avail_m = sorted(all_months_df[all_months_df["year"] == sel_y]["month"].tolist())
        with m2:
            sel_m = st.selectbox("Month", options=avail_m, index=len(avail_m) - 1, format_func=lambda m: MONTH_NAMES[m], key="p2_m_num")
        with m3:
            m_comp = st.segmented_control("vs.", options=["YoY", "MoM"], default="YoY", key="p2_m_comp") or "YoY"
        curr_start_ms = month_start_ts(sel_y, sel_m)
        curr_end_ms = curr_start_ms
        period_label = f"{sel_y}-{sel_m:02d}"
        by, bm = (sel_y - 1, sel_m) if m_comp == "YoY" else ((sel_y - 1, 12) if sel_m == 1 else (sel_y, sel_m - 1))
        if ((all_months_df["year"] == by) & (all_months_df["month"] == bm)).any():
            base_start_ms = month_start_ts(by, bm)
            base_end_ms = base_start_ms
            baseline_label = f"{by}-{bm:02d} ({m_comp})"
        comp_cur_start_ms, comp_cur_end_ms = curr_start_ms, curr_end_ms

# ---------------------------------------------------------------------------
# Compute Global 3-Population Slices (BEFORE any Borough/Zone map filters!)
# ---------------------------------------------------------------------------
cur_sl = enrich_slice(fact_geo, dim_loc, curr_start_ms, curr_end_ms, active_services)
comp_cur_sl = cur_sl if (comp_cur_start_ms == curr_start_ms and comp_cur_end_ms == curr_end_ms) else enrich_slice(fact_geo, dim_loc, comp_cur_start_ms, comp_cur_end_ms, active_services)
base_sl = enrich_slice(fact_geo, dim_loc, base_start_ms, base_end_ms, active_services) if (base_start_ms is not None and base_end_ms is not None) else None


# ---------------------------------------------------------------------------
# Context Banner
# ---------------------------------------------------------------------------
status_badge = (
    '<span class="badge badge-ytd">Partial YTD (Matched Baseline)</span>'
    if is_partial_ytd
    else '<span class="badge badge-complete">Complete</span>'
)
svc_label = "All 4 Services" if fhv_toggle == "All 4 Services" else "Yellow + Green + HVFHV (Excl. FHV)"

st.markdown(
    f"""
    <div class="context-banner">
      <div>
        <strong>Active:</strong> {period_label} ({cur_sl['start_ms'].strftime('%Y-%m-%d')} → {cur_sl['end_date'].strftime('%Y-%m-%d')}, {cur_sl['calendar_days']}d)
        &nbsp;•&nbsp; <strong>Baseline:</strong> {baseline_label}
        &nbsp;•&nbsp; <strong>Services:</strong> {svc_label}
      </div>
      <div>
        {status_badge}
        <span class="badge badge-mock">MOCK DATA PROTOTYPE</span>
      </div>
    </div>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Row 1 — 4 Snapshot KPI Cards (Computed Globally BEFORE Borough/Zone Filter)
# ---------------------------------------------------------------------------
N = cur_sl["N"]
P = cur_sl["P"]
D = cur_sl["D"]
B = cur_sl["B"]
p_cov = 100.0 * P / N if N > 0 else 0.0
d_cov = 100.0 * D / N if N > 0 else 0.0
b_cov = 100.0 * B / N if N > 0 else 0.0
inter_pct = 100.0 * cur_sl["inter_boro"] / B if B > 0 else 0.0

k1, k2, k3, k4 = st.columns(4)
with k1:
    st.metric("Mapped NYC Pickups (P)", fmt_compact(P), f"{p_cov:.2f}% of N ({fmt_compact(N)})", delta_color="off")
with k2:
    st.metric("Mapped NYC Drop-offs (D)", fmt_compact(D), f"{d_cov:.2f}% of N ({fmt_compact(N)})", delta_color="off")
with k3:
    st.metric("Inter-Borough Share (of B)", f"{inter_pct:.2f}%", f"{fmt_compact(cur_sl['inter_boro'])} trips", delta_color="off")
with k4:
    if cur_sl["fhv_N"] > 0:
        fhv_pu_pct = 100.0 * cur_sl["fhv_P"] / cur_sl["fhv_N"]
        fhv_b_pct = 100.0 * cur_sl["fhv_B"] / cur_sl["fhv_N"]
        cov_delta = f"FHV PU: {fhv_pu_pct:.1f}% • Pair: {fhv_b_pct:.1f}%"
    else:
        cov_delta = "Standard FHV excluded"
    st.metric("Complete Pair Coverage (B / N)", f"{b_cov:.2f}%", cov_delta, delta_color="off")

st.markdown(
    '<div class="section-caption">ℹ️ Pickups (<b>P</b>) and Drop-offs (<b>D</b>) cover slightly different subsets of <b>N</b>—so <b>D − P</b> reflects missing-location coverage differences, <i>not</i> net flow. Net Flow is computed strictly from complete NYC pairs (<b>B</b>).</div>',
    unsafe_allow_html=True,
)
st.markdown("---")


# ---------------------------------------------------------------------------
# Row 2 — Map Hero Controls (Placed Right Above the Map & Ranking!)
# ---------------------------------------------------------------------------
st.markdown("### Interactive NYC Map & Ranking")

rb1, rb2, rb3, rb4 = st.columns([1.45, 1.45, 1.75, 3.2])

with rb2:
    scope_borough = st.selectbox("Borough Scope", options=BOROUGH_OPTIONS, index=0, key="p2_boro_scope")

# Auto-switch Map Level to Taxi Zones when user selects a specific borough
if scope_borough != st.session_state["prev_boro_scope"]:
    if scope_borough != "All NYC":
        st.session_state["p2_map_level"] = "Taxi Zones"
    st.session_state["prev_boro_scope"] = scope_borough

with rb1:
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

with rb4:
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

with rb3:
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

ep_label = "Complete Pairs (B)" if map_metric == "Net Flow" else endpoint

# Compute geo metrics using the local map controls
cur_geo, parent_denom = compute_geo_metrics(cur_sl, map_level, endpoint, scope_borough, dim_loc)
if base_sl is not None:
    comp_cur_geo, _ = compute_geo_metrics(comp_cur_sl, map_level, endpoint, scope_borough, dim_loc)
    base_geo, _ = compute_geo_metrics(base_sl, map_level, endpoint, scope_borough, dim_loc)
    b_lookup = base_geo.set_index("entity_id")["total_trips"].to_dict()
    c_lookup = comp_cur_geo.set_index("entity_id")["total_trips"].to_dict()
    cur_geo["prior_trips"] = cur_geo["entity_id"].map(b_lookup).fillna(0.0)
    cur_geo["comp_cur_trips"] = cur_geo["entity_id"].map(c_lookup).fillna(0.0)
    cur_geo["growth_pct"] = np.where(
        cur_geo["prior_trips"] > 0,
        100.0 * (cur_geo["comp_cur_trips"] - cur_geo["prior_trips"]) / cur_geo["prior_trips"],
        np.nan,
    )
else:
    cur_geo["prior_trips"] = np.nan
    cur_geo["comp_cur_trips"] = np.nan
    cur_geo["growth_pct"] = np.nan

metric_spec = {
    "Avg Daily": ("avg_daily", "Trips / Day", False, "Blues", ",.0f", ""),
    "Total Trips": ("total_trips", "Total Trips", False, "Blues", ",.0f", ""),
    "Geo Share %": ("geo_share_pct", "Geo Share (%)", False, "Blues", ".2f", "%"),
    "Growth %": ("growth_pct", "Growth (%)", True, "RdBu", "+.2f", "%"),
    "Net Flow": ("net_flow", "Net Flow (In − Out)", True, "RdBu", "+,.0f", ""),
}
m_col, m_label, is_diverging, cscale, m_fmt, m_suf = metric_spec[map_metric]

r2_left, r2_right = st.columns([1.48, 1.0])

with r2_left:
    st.markdown(f"#### NYC {map_level} Map — {map_metric}")
    st.markdown(
        f'<div class="section-caption">Official NYC Taxi Zones GeoJSON (EWR 1, 264, 265 &amp; -1 excluded) • View: <b>{scope_borough}</b> • {ep_label}</div>',
        unsafe_allow_html=True,
    )

    if map_metric == "Growth %" and base_sl is None:
        st.info("No prior baseline exists for this period, so `Growth %` cannot be mapped. Pick another year/metric.")
    else:
        nyc_poly_df = dim_loc[dim_loc["is_nyc"]][["location_key", "borough", "zone_name"]].copy()
        if scope_borough != "All NYC":
            nyc_poly_df = nyc_poly_df[nyc_poly_df["borough"] == scope_borough]

        if map_level == "Boroughs":
            map_df = nyc_poly_df.merge(
                cur_geo[["entity_id", "total_trips", "avg_daily", "geo_share_pct", "growth_pct", "net_flow", "prior_trips"]],
                left_on="borough",
                right_on="entity_id",
                how="left",
            )
            hover_name = "borough"
            hover_data = {
                "zone_name": True,
                "location_key": False,
                "total_trips": ":,.0f",
                "avg_daily": ":,.0f",
                "geo_share_pct": ":.2f",
                "net_flow": ":+,.0f",
            }
            if base_sl is not None:
                hover_data["growth_pct"] = ":+.2f"
        else:
            map_df = nyc_poly_df.merge(
                cur_geo[["entity_id", "total_trips", "avg_daily", "geo_share_pct", "growth_pct", "net_flow", "prior_trips"]],
                left_on="location_key",
                right_on="entity_id",
                how="left",
            )
            hover_name = "zone_name"
            hover_data = {
                "borough": True,
                "location_key": True,
                "total_trips": ":,.0f",
                "avg_daily": ":,.0f",
                "geo_share_pct": ":.2f",
                "net_flow": ":+,.0f",
            }
            if base_sl is not None:
                hover_data["growth_pct"] = ":+.2f"

        # Restrict GeoJSON to active borough when zoomed in so fitbounds is razor-tight
        if scope_borough != "All NYC":
            active_gj = {
                "type": "FeatureCollection",
                "features": [f for f in nyc_geojson["features"] if f["properties"].get("borough") == scope_borough],
            }
        else:
            active_gj = nyc_geojson

        common_kwargs = dict(
            data_frame=map_df,
            geojson=active_gj,
            locations="location_key",
            featureidkey="properties.locationid",
            color=m_col,
            color_continuous_scale=cscale,
            color_continuous_midpoint=0.0 if is_diverging else None,
            hover_name=hover_name,
            hover_data=hover_data,
            labels={m_col: m_label, "zone_name": "Zone", "borough": "Borough", "location_key": "Zone ID"},
        )

        if map_renderer.startswith("SVG"):
            # Pure SVG Geo choropleth — zero WebGL / MapLibre required!
            # Layer 1: Surrounding NY / NJ / CT counties in neutral grey so NYC sits in real geography.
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

            # Layer 1b: When zoomed to one borough, show the other 4 boroughs in soft grey context.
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

            # Layer 2: Active choropleth (official 5-borough polygons OR individual NYC taxi zones).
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
                        f"Geo Share: {r['geo_share_pct']:.2f}%",
                        f"Net Flow (B): {int(round(r['net_flow'])):+,d}",
                    ]
                    if base_sl is not None:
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
                zone_df = map_df.copy()
                zone_hover = []
                for r in zone_df.to_dict("records"):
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
                    if base_sl is not None:
                        g_txt = f"{r['growth_pct']:+.2f}%" if pd.notna(r["growth_pct"]) else "N/A"
                        lines.append(f"Growth: {g_txt}")
                    zone_hover.append("<br>".join(lines))
                fig_map.add_trace(
                    go.Choropleth(
                        geojson=active_gj,
                        locations=zone_df["location_key"].tolist(),
                        featureidkey="properties.locationid",
                        z=zone_df[m_col].to_numpy(),
                        coloraxis="coloraxis",
                        marker_line_color="rgba(51,65,85,0.42)",
                        marker_line_width=0.45,
                        hovertext=zone_hover,
                        hovertemplate="%{hovertext}<extra></extra>",
                    )
                )

            # Layer 3: Crisp outer NYC & 5-borough boundary lines on top in BOTH Boroughs and Taxi Zones views.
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
                    line={"color": "#0F172A" if scope_borough == "All NYC" else "#475569", "width": 1.8 if scope_borough == "All NYC" else 1.25},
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
            if USE_CHOROPLETH_MAP:
                fig_map = px.choropleth_map(
                    **common_kwargs,
                    map_style="carto-positron",
                    center={"lat": view_cfg["lat"], "lon": view_cfg["lon"]},
                    zoom=view_cfg["zoom"],
                    opacity=0.82,
                )
            else:
                fig_map = px.choropleth_mapbox(
                    **common_kwargs,
                    mapbox_style="carto-positron",
                    center={"lat": view_cfg["lat"], "lon": view_cfg["lon"]},
                    zoom=view_cfg["zoom"],
                    opacity=0.82,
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
    share_note = f"Parent denominator: `{fmt_compact(parent_denom)}` ({scope_borough})" if map_metric == "Geo Share %" else f"Sorted by `{map_metric}`"
    st.markdown(f'<div class="section-caption">{share_note}</div>', unsafe_allow_html=True)

    if map_metric == "Growth %" and base_sl is None:
        st.info("No prior baseline exists for Growth % ranking.")
    else:
        rank_df = cur_geo.dropna(subset=[m_col]).copy()
        if map_metric == "Net Flow":
            rank_df = rank_df.reindex(rank_df["net_flow"].abs().sort_values(ascending=False).index)
        else:
            rank_df = rank_df.sort_values(m_col, ascending=False)
        top_n = 5 if map_level == "Boroughs" else 15
        rank_df = rank_df.head(top_n).iloc[::-1]  # reverse for top-down horizontal bar

        if is_diverging:
            bar_colors = ["#2563EB" if v >= 0 else "#DC2626" for v in rank_df[m_col]]
        else:
            bar_colors = "#3B82F6"

        hover_texts = []
        bar_labels = []
        for r in rank_df.to_dict("records"):
            val = r[m_col]
            if map_metric == "Growth %":
                bar_labels.append(f"{val:+.1f}% ({fmt_compact(r['comp_cur_trips'])})")
                hover_texts.append(
                    f"<b>{r['label']}</b><br>"
                    f"Growth: {val:+.2f}%<br>"
                    f"Current: {fmt_int(r['comp_cur_trips'])}<br>"
                    f"Baseline: {fmt_int(r['prior_trips'])}"
                )
            elif map_metric == "Net Flow":
                bar_labels.append(f"{fmt_compact(val, signed=True)}")
                hover_texts.append(
                    f"<b>{r['label']}</b><br>"
                    f"Net Flow (B): {fmt_int(val)}<br>"
                    f"Incoming (B): {fmt_int(r['in_b'])}<br>"
                    f"Outgoing (B): {fmt_int(r['out_b'])}"
                )
            elif map_metric == "Geo Share %":
                bar_labels.append(f"{val:.2f}% ({fmt_compact(r['total_trips'])})")
                hover_texts.append(
                    f"<b>{r['label']}</b><br>"
                    f"Share of {scope_borough}: {val:.2f}%<br>"
                    f"Trips: {fmt_int(r['total_trips'])}"
                )
            else:
                bar_labels.append(fmt_compact(val))
                hover_texts.append(
                    f"<b>{r['label']}</b><br>"
                    f"{m_label}: {fmt_int(val)}<br>"
                    f"Total Trips: {fmt_int(r['total_trips'])}<br>"
                    f"Share: {r['geo_share_pct']:.2f}%"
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
            margin={"l": 10, "r": 55, "t": 10, "b": 10},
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

    ep_flag = "pu_is_nyc" if ep_name == "Pickups" else "do_is_nyc"
    ep_loc_key = "pickup_key" if ep_name == "Pickups" else "dropoff_key"
    ep_boro_col = "pu_borough" if ep_name == "Pickups" else "do_borough"

    # Keep only valid mapped NYC endpoints for active services
    sankey_src = cur_sl["df"][
        cur_sl["df"][ep_flag] & cur_sl["df"]["service_code"].isin(active_services)
    ].copy()
    if scope_borough != "All NYC":
        sankey_src = sankey_src[sankey_src[ep_boro_col] == scope_borough]

    if sankey_src.empty:
        st.info("No mapped trips found for the current filters.")
    else:
        zone_name_lookup = dim_loc.set_index("location_key")["zone_name"].to_dict()

        if scope_borough == "All NYC":
            flow_df = (
                sankey_src.groupby(["service_code", ep_boro_col], as_index=False)["recorded_trips"]
                .sum()
                .rename(columns={ep_boro_col: "target_name"})
            )
            area_totals_s = flow_df.groupby("target_name")["recorded_trips"].sum().sort_values(ascending=False)
            right_names = area_totals_s.index.tolist()
            scope_word = "NYC"
        else:
            other_label = f"Other {scope_borough} Zones"
            zone_totals_s = (
                sankey_src.groupby(ep_loc_key)["recorded_trips"].sum().sort_values(ascending=False)
            )
            top8_ids = set(zone_totals_s.head(8).index.tolist())
            sankey_src["target_name"] = sankey_src[ep_loc_key].map(
                lambda k: f"{zone_name_lookup.get(k, k)} ({k})" if k in top8_ids else other_label
            )
            flow_df = (
                sankey_src.groupby(["service_code", "target_name"], as_index=False)["recorded_trips"]
                .sum()
            )
            area_totals_s = flow_df.groupby("target_name")["recorded_trips"].sum().sort_values(ascending=False)
            # Keep Top 8 ranked descending and place aggregated "Other" bucket neatly at the bottom
            right_names = [n for n in area_totals_s.index.tolist() if n != other_label]
            if other_label in area_totals_s.index:
                right_names.append(other_label)
            scope_word = scope_borough

        svc_totals = flow_df.groupby("service_code")["recorded_trips"].sum().to_dict()
        area_totals = area_totals_s.to_dict()
        diagram_total = float(flow_df["recorded_trips"].sum())

        left_codes = [sc for sc in active_services if svc_totals.get(sc, 0.0) > 0]
        left_labels = [f"{SERVICE_META[sc]['short']} ({fmt_compact(svc_totals[sc])})" for sc in left_codes]
        right_labels = [f"{name} ({fmt_compact(area_totals[name])})" for name in right_names]

        node_labels = left_labels + right_labels
        node_colors = [
            hex_to_rgba(
                SERVICE_META[sc]["color"],
                0.30 if (focused_code is not None and sc != focused_code) else 0.95,
            )
            for sc in left_codes
        ] + [
            "#94A3B8" if name.startswith("Other ") else "#475569"
            for name in right_names
        ]
        node_custom = [
            [
                SERVICE_META[sc]["name"],
                fmt_int(svc_totals[sc]),
                (100.0 * svc_totals[sc] / diagram_total) if diagram_total > 0 else 0.0,
            ]
            for sc in left_codes
        ] + [
            [
                name,
                fmt_int(area_totals[name]),
                (100.0 * area_totals[name] / diagram_total) if diagram_total > 0 else 0.0,
            ]
            for name in right_names
        ]

        src_idx_map = {sc: i for i, sc in enumerate(left_codes)}
        tgt_idx_map = {name: len(left_codes) + j for j, name in enumerate(right_names)}

        # Order links to match left-node then right-node order for clean ribbon stacking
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

            if focused_code is None:
                alpha = 0.40
            elif sc == focused_code:
                alpha = 0.75
            else:
                alpha = 0.10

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
                    "label": node_labels,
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

    if fhv_toggle == "All 4 Services" and cur_sl["fhv_N"] > 0:
        fhv_ep_rows = cur_sl["df"][cur_sl["df"]["service_code"] == "FHV"]
        fhv_ep_mapped = float(fhv_ep_rows[fhv_ep_rows[ep_flag]]["recorded_trips"].sum())
        fhv_ep_pct = 100.0 * fhv_ep_mapped / cur_sl["fhv_N"]
        ep_singular = "pickup" if ep_name == "Pickups" else "drop-off"
        st.caption(
            f"⚠️ **Standard FHV {ep_singular} coverage:** `{fhv_ep_pct:.1f}%` of FHV records have a mapped NYC {ep_singular} citywide — unmapped/missing rows are excluded from this flow."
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

    both_df = cur_sl["both_df"]
    od_counts = (
        both_df.groupby(["pu_borough", "do_borough"])["recorded_trips"]
        .sum()
        .unstack(fill_value=0)
        .reindex(index=NYC_BOROUGHS, columns=NYC_BOROUGHS, fill_value=0)
        .astype(float)
    )
    if od_mode == "Trip Counts":
        z_vals = od_counts.to_numpy()
        z_text = [[fmt_compact(v) for v in row] for row in z_vals]
        hover_t = "Origin: <b>%{y}</b><br>Destination: <b>%{x}</b><br>Complete Pairs (B): %{z:,.0f}<extra></extra>"
        cbar_title = "Trips (B)"
    else:
        row_sums = od_counts.sum(axis=1).replace(0, np.nan)
        z_df = od_counts.div(row_sums, axis=0) * 100.0
        z_vals = z_df.to_numpy()
        z_text = [[f"{v:.1f}%" if pd.notna(v) else "0.0%" for v in row] for row in z_vals]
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

    # Compact Corridor Drill-Down (Top 10 Zone-to-Zone for selected cell)
    cd1, cd2 = st.columns(2)
    with cd1:
        orig_b = st.selectbox("Drill-down Origin Borough", options=NYC_BOROUGHS, index=0, key="p2_od_orig")
    with cd2:
        dest_b = st.selectbox("Drill-down Destination Borough", options=NYC_BOROUGHS, index=1, key="p2_od_dest")

    zone_name_map = dim_loc.set_index("location_key")["zone_name"].to_dict()
    corr_df = (
        both_df[(both_df["pu_borough"] == orig_b) & (both_df["do_borough"] == dest_b)]
        .groupby(["pickup_key", "dropoff_key"], as_index=False)["recorded_trips"]
        .sum()
        .sort_values("recorded_trips", ascending=False)
        .head(10)
    )
    cell_total = float(od_counts.loc[orig_b, dest_b])
    if corr_df.empty:
        st.caption("No complete-pair trips found for this corridor.")
    else:
        corr_display = pd.DataFrame(
            {
                "Origin Zone": corr_df["pickup_key"].map(lambda k: f"{zone_name_map.get(k, k)} ({k})"),
                "Destination Zone": corr_df["dropoff_key"].map(lambda k: f"{zone_name_map.get(k, k)} ({k})"),
                "Complete Pairs (B)": corr_df["recorded_trips"].map(fmt_int),
                "Cell Share %": (100.0 * corr_df["recorded_trips"] / cell_total).map(lambda v: f"{v:.2f}%") if cell_total > 0 else "0.00%",
            }
        )
        st.dataframe(corr_display, hide_index=True, width="stretch", height=210)

st.markdown("---")


# ---------------------------------------------------------------------------
# Row 4 — Airport Activity Strip + Collapsible Math Reconciliation Expander
# ---------------------------------------------------------------------------
st.markdown("#### Airport Activity Strip")
ep_key_air = "pickup_key" if endpoint == "Pickups" else "dropoff_key"
air_counts = cur_sl["df"].groupby(ep_key_air)["recorded_trips"].sum().to_dict()

a1, a2, a3 = st.columns(3)
with a1:
    jfk = float(air_counts.get(132, 0.0))
    st.metric(f"JFK Airport (Zone 132 · Queens)", fmt_compact(jfk), f"{endpoint} • {fmt_compact(jfk / cur_sl['calendar_days'])}/day", delta_color="off")
with a2:
    lga = float(air_counts.get(138, 0.0))
    st.metric(f"LaGuardia / LGA (Zone 138 · Queens)", fmt_compact(lga), f"{endpoint} • {fmt_compact(lga / cur_sl['calendar_days'])}/day", delta_color="off")
with a3:
    ewr = float(air_counts.get(1, 0.0))
    st.metric(f"Newark / EWR (Zone 1 · Outside NYC)", fmt_compact(ewr), f"{endpoint} • Excluded from NYC shares & net flow", delta_color="off")

st.caption("ℹ️ **JFK (132)** and **LGA (138)** are inside Queens (`is_nyc = True`). **EWR (1)** is in New Jersey (`is_nyc = False`) so it is shown here for context and excluded from NYC-only maps, shares, and net flow.")

with st.expander("🔍 Page 2 Math & Reconciliation Checks", expanded=False):
    # Compute Borough-level net flows & geographic shares strictly from full sets
    boro_geo, _ = compute_geo_metrics(cur_sl, "Boroughs", endpoint, "All NYC", dim_loc)
    zone_geo_all, _ = compute_geo_metrics(cur_sl, "Taxi Zones", endpoint, "All NYC", dim_loc)

    check1_lhs = cur_sl["both_valid"] + cur_sl["pickup_only"] + cur_sl["dropoff_only"] + cur_sl["neither_valid"]
    check2_lhs = float(boro_geo["net_flow"].sum())
    check3_lhs = cur_sl["inter_boro"] + cur_sl["intra_boro"]
    check4_lhs = float(od_counts.to_numpy().sum())
    check5_boro = float(boro_geo["geo_share_pct"].sum())
    check5_zone = float(zone_geo_all["geo_share_pct"].sum())

    checks = [
        {
            "Check": "1. N == both_valid + pickup_only + dropoff_only + neither_valid",
            "Left Side": fmt_int(check1_lhs),
            "Target": fmt_int(N),
            "Status": "PASS" if abs(check1_lhs - N) < 1e-3 else "FAIL",
        },
        {
            "Check": "2. SUM(5 Borough Net Flows) == 0",
            "Left Side": f"{check2_lhs:,.2f}",
            "Target": "0.00",
            "Status": "PASS" if abs(check2_lhs) < 1e-3 else "FAIL",
        },
        {
            "Check": "3. Inter-Borough + Intra-Borough == B",
            "Left Side": fmt_int(check3_lhs),
            "Target": fmt_int(B),
            "Status": "PASS" if abs(check3_lhs - B) < 1e-3 else "FAIL",
        },
        {
            "Check": "4. SUM(Full 5×5 OD Matrix) == B",
            "Left Side": fmt_int(check4_lhs),
            "Target": fmt_int(B),
            "Status": "PASS" if abs(check4_lhs - B) < 1e-3 else "FAIL",
        },
        {
            "Check": "5a. SUM(5 Borough Shares) == 100.00%",
            "Left Side": f"{check5_boro:.6f}%",
            "Target": "100.000000%",
            "Status": "PASS" if abs(check5_boro - 100.0) < 1e-6 else "FAIL",
        },
        {
            "Check": "5b. SUM(All 262 NYC Zone Shares) == 100.00%",
            "Left Side": f"{check5_zone:.6f}%",
            "Target": "100.000000%",
            "Status": "PASS" if abs(check5_zone - 100.0) < 1e-6 else "FAIL",
        },
    ]
    st.dataframe(pd.DataFrame(checks), hide_index=True, width="stretch")

    st.caption(
        "**5 Borough Complete-Pair Net Flows:** "
        + " • ".join(f"{r['entity_id']}: `{fmt_compact(r['net_flow'], signed=True)}`" for r in boro_geo.to_dict("records"))
    )
