"""
Page 5: Data Engineering Pipeline Control Panel (LIVE TELEMETRY).

Pure Data Engineering observability wired read-only to:
  - MinIO S3 API (`bronze/` and `silver/` physical footprints + `_delta_log`)
  - PostgreSQL (`nyc_mobility.gold.*` storage via `pg_class` & 4 `*_coverage` tables)
  - Airflow metadata DB (`airflow` DB) + local `./logs/` task log tail viewer

Run locally:
    PYTHONPATH=. streamlit run src/dashboard/page5_pipeline_health.py --server.port 8508
"""

from __future__ import annotations

import sys
from pathlib import Path

# Allow direct `streamlit run src/dashboard/page5_pipeline_health.py` without PYTHONPATH
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.pipeline_telemetry import (
    SERVICES,
    get_service_health,
    load_airflow_telemetry,
    load_bronze_silver_gold_counts,
    load_postgres_gold_storage,
    read_airflow_task_log,
    scan_minio_bronze_and_silver,
)


st.set_page_config(
    page_title="Data Engineering Control Panel",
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
      .pill-live { background: #DBEAFE; color: #1E40AF; border: 1px solid #93C5FD; }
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


SVC_LABEL = {"YELLOW": "Yellow", "GREEN": "Green", "FHV": "FHV", "HVFHV": "HVFHV"}
SVC_COLOR = {"YELLOW": "#F59E0B", "GREEN": "#10B981", "FHV": "#8B5CF6", "HVFHV": "#3B82F6"}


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
    Readable Data Engineering Scorecard showing each Gold mart's target grain,
    live PostgreSQL row count, compression multiplier, and % of Silver rows eliminated.
    """
    st.markdown("**Gold Mart Row Compression Scorecard**")

    if total_silver_rows <= 0 or gold_storage_df.empty:
        st.info("Waiting for Silver and Gold metadata to compute compression ratios.")
        return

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

    scope_note = (
        " *(PostgreSQL `pg_class` counts reflect full loaded warehouse totals.)*"
        if single_year_selected
        else ""
    )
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


def _status_pill(label: str, ok: bool) -> str:
    cls = "pill-ok" if ok else "pill-off"
    icon = "🟢" if ok else "🔴"
    return f'<span class="pill {cls}">{icon} {label}</span>'


def _build_inventory_frame(bronze_df: pd.DataFrame, coverage_df: pd.DataFrame) -> pd.DataFrame:
    """Merge live MinIO Bronze files with `gold.*_coverage` audit rows."""
    if not bronze_df.empty:
        b_grp = bronze_df.groupby(["year_month", "service_code"], as_index=False).agg(
            bronze_mb=("size_mb", "sum"),
            bronze_files=("file_name", "count"),
        )
        b_grp["has_bronze"] = True
    else:
        b_grp = pd.DataFrame(columns=["year_month", "service_code", "bronze_mb", "bronze_files", "has_bronze"])

    if not coverage_df.empty:
        inv = b_grp.merge(coverage_df, on=["year_month", "service_code"], how="outer")
    else:
        inv = b_grp.copy()
        for col in (
            "source_rows",
            "bad_pickup_rows",
            "outside_month_rows",
            "void_rows",
            "eligible_rows",
        ):
            inv[col] = 0
        for col in ("market_status", "geo_status", "temporal_status", "financial_status"):
            inv[col] = None

    if inv.empty:
        return inv

    inv["year"] = inv["year_month"].str[:4].astype(int)
    inv["has_bronze"] = inv["has_bronze"].fillna(False).astype(bool)
    inv["bronze_mb"] = inv["bronze_mb"].fillna(0.0).astype(float)
    for col in ("source_rows", "bad_pickup_rows", "outside_month_rows", "void_rows", "eligible_rows"):
        inv[col] = inv[col].fillna(0).astype("int64")

    inv["has_silver"] = inv["eligible_rows"] > 0
    inv["has_market"] = inv["market_status"].eq("READY")
    inv["has_geo"] = inv["geo_status"].eq("READY")
    inv["has_temporal"] = inv["temporal_status"].eq("READY")
    inv["has_financial"] = inv["financial_status"].isin(["READY", "UNSUPPORTED"])
    return inv


# ---------------------------------------------------------------------------
# Load Live Telemetry
# ---------------------------------------------------------------------------
health = get_service_health()
minio_data = scan_minio_bronze_and_silver()
cov_data = load_bronze_silver_gold_counts()
pg_data = load_postgres_gold_storage()
af_data = load_airflow_telemetry()

bronze_df = minio_data["bronze_df"]
silver_health_df = minio_data["silver_health_df"]
silver_by_year_df = minio_data["silver_by_year_df"]
meta_tables_df = minio_data["meta_tables_df"]
coverage_df = cov_data["coverage_df"]
mart_df = cov_data["mart_df"]
pg_gold_df = pg_data["df"]

inv_df = _build_inventory_frame(bronze_df, coverage_df)


# ---------------------------------------------------------------------------
# Header Bar: Title, Live Status Pills, Year Filter & Refresh Button
# ---------------------------------------------------------------------------
h_left, h_mid, h_yr, h_btn = st.columns([2.2, 1.60, 0.95, 0.72], vertical_alignment="bottom")
with h_left:
    st.title("⚙️ Data Engineering Control Panel")
with h_mid:
    st.markdown(
        '<div class="status-pills">'
        f'{_status_pill("MinIO", health["minio"]["ok"])}'
        f'{_status_pill("Postgres Gold", health["postgres_gold"]["ok"])}'
        f'{_status_pill("Airflow", health["airflow"]["ok"])}'
        '<span class="pill pill-live">LIVE TELEMETRY</span>'
        "</div>",
        unsafe_allow_html=True,
    )
with h_yr:
    years_int = sorted(inv_df["year"].unique().tolist()) if not inv_df.empty else []
    years_avail = ["All"] + [str(y) for y in years_int]
    year_filter = (
        st.segmented_control(
            "Year",
            options=years_avail,
            default="All",
            selection_mode="single",
            key="p5_live_year",
        )
        or "All"
    )
with h_btn:
    if st.button("🔄 Refresh Telemetry", width="stretch"):
        st.cache_data.clear()
        st.rerun()

# Surface any upstream connection issues cleanly without crashing the page
errors = []
if not minio_data["ok"]:
    errors.append(f"MinIO scan failed: {minio_data['error']}")
if not cov_data["ok"]:
    errors.append(f"Coverage query failed: {cov_data['error']}")
if not pg_data["ok"]:
    errors.append(f"Postgres storage query failed: {pg_data['error']}")
for msg in errors:
    st.error(msg, icon="⚠️")

# Apply Year filter
if year_filter == "All":
    b_filt = bronze_df.copy()
    i_filt = inv_df.copy()
    m_filt = mart_df.copy()
    s_yr_filt = silver_by_year_df.copy()
    silver_gb = float(silver_health_df["total_size_gb"].sum()) if not silver_health_df.empty else 0.0
else:
    yf = int(year_filter)
    b_filt = bronze_df[bronze_df["year"] == yf].copy() if not bronze_df.empty else bronze_df.copy()
    i_filt = inv_df[inv_df["year"] == yf].copy() if not inv_df.empty else inv_df.copy()
    m_filt = mart_df[mart_df["year"] == yf].copy() if not mart_df.empty else mart_df.copy()
    s_yr_filt = (
        silver_by_year_df[silver_by_year_df["year"] == yf].copy()
        if not silver_by_year_df.empty
        else silver_by_year_df.copy()
    )
    silver_gb = float(s_yr_filt["size_gb"].sum()) if not s_yr_filt.empty else 0.0

st.markdown("")


# ---------------------------------------------------------------------------
# Row 1 — 4 Scale-Down KPI Cards
# ---------------------------------------------------------------------------
n_years = int(b_filt["year"].nunique()) if not b_filt.empty else 0
n_months = int(b_filt["year_month"].nunique()) if not b_filt.empty else 0
n_files = len(b_filt)
bronze_mb = float(b_filt["size_mb"].sum()) if not b_filt.empty else 0.0
bronze_gb = bronze_mb / 1024.0

raw_rows = int(i_filt["source_rows"].sum()) if not i_filt.empty else 0
elig_rows = int(i_filt["eligible_rows"].sum()) if not i_filt.empty else 0
quar_rows = (
    int(
        i_filt["bad_pickup_rows"].sum()
        + i_filt["outside_month_rows"].sum()
        + i_filt["void_rows"].sum()
    )
    if not i_filt.empty
    else 0
)
quar_pct = (100.0 * quar_rows / max(raw_rows, 1)) if raw_rows > 0 else 0.0

gold_mb_total = float(pg_gold_df["total_mb"].sum()) if not pg_gold_df.empty else 0.0
gold_note_suffix = " (full DB)" if year_filter != "All" else ""
if bronze_mb > 0 and gold_mb_total > 0 and year_filter == "All":
    red_pct = 100.0 * (1.0 - gold_mb_total / bronze_mb)
    smaller_x = bronze_mb / gold_mb_total
    gold_delta = f"{red_pct:.1f}% reduction · {smaller_x:.1f}× smaller"
else:
    gold_delta = f"{len(pg_gold_df)} gold objects{gold_note_suffix}"

k1, k2, k3, k4 = st.columns(4)
with k1:
    st.metric(
        "Ingested Coverage",
        f"{n_months} mo · {n_years} yr",
        f"{n_files} Bronze Parquet files",
        delta_color="off",
    )
with k2:
    st.metric(
        "Bronze Raw Size",
        f"{bronze_gb:.2f} GB",
        f"{fmt_compact(raw_rows)} raw rows audited",
        delta_color="off",
    )
with k3:
    st.metric(
        "Silver Delta Size",
        f"{silver_gb:.2f} GB",
        f"{fmt_compact(elig_rows)} eligible · {quar_pct:.4f}% quar.",
        delta_color="off",
    )
with k4:
    st.metric(
        "Gold Postgres Size",
        fmt_gb_mb(gold_mb_total),
        gold_delta,
        delta_color="off",
    )


# ---------------------------------------------------------------------------
# Row 2 (50% / 50%) — Storage Reduction Funnel & Gold Compression Scorecard
# ---------------------------------------------------------------------------
st.markdown("---")
r2_left, r2_right = st.columns(2, gap="medium")

with r2_left:
    st.markdown("#### Storage Reduction Funnel (Bronze → Silver → Gold)")
    st.markdown(
        '<div class="section-caption">Physical storage footprint across Medallion layers '
        '(Silver Parquet excl. <code>_delta_log</code>; Gold incl. PostgreSQL indexes)</div>',
        unsafe_allow_html=True,
    )

    fig_fun = go.Figure(
        go.Funnel(
            y=["Bronze (Raw Parquet)", "Silver (Delta Parquet)", "Gold (PostgreSQL + Indexes)"],
            x=[bronze_gb, silver_gb, gold_mb_total / 1024.0],
            textinfo="value+percent initial",
            texttemplate="%{value:.2f} GB<br>(%{percentInitial:.1%})",
            marker={"color": ["#92400E", "#64748B", "#CA8A04"]},
            connector={"line": {"color": "rgba(148,163,184,0.35)", "width": 1.5}},
        )
    )
    fig_fun.update_layout(
        height=300,
        margin={"l": 10, "r": 16, "t": 12, "b": 12},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_fun, width="stretch")

with r2_right:
    with st.container(border=True):
        all_time_silver_rows = int(inv_df["eligible_rows"].sum()) if not inv_df.empty else 0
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

if i_filt.empty:
    st.info("No inventory records found in MinIO or PostgreSQL.")
else:
    ym_cols = sorted(i_filt["year_month"].unique().tolist())
    z_inv = np.zeros((len(SERVICES), len(ym_cols)), dtype=float)
    hov_inv = [["" for _ in ym_cols] for _ in SERVICES]
    i_lookup = {(r.service_code, r.year_month): r for r in i_filt.itertuples(index=False)}

    for si, svc in enumerate(SERVICES):
        for mi, ym in enumerate(ym_cols):
            r = i_lookup.get((svc, ym))
            if r is None:
                z_inv[si, mi] = 1
                hov_inv[si][mi] = f"<b>{SVC_LABEL[svc]} · {ym}</b><br>Status: MISSING (Not in Bronze)"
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
                fin_lbl = "✓" if r.has_financial else "—"
                if getattr(r, "financial_status", None) == "UNSUPPORTED":
                    fin_lbl = "N/A"
                hov_inv[si][mi] = (
                    f"<b>{SVC_LABEL[svc]} · {ym}</b><br>"
                    f"Status: {st_txt}<br>"
                    f"Bronze: {r.bronze_mb:.2f} MB ({fmt_int(r.source_rows)} raw)<br>"
                    f"Silver: {fmt_int(r.eligible_rows)} eligible<br>"
                    f"Gold: Mkt={'✓' if r.has_market else '—'} · Geo={'✓' if r.has_geo else '—'} · "
                    f"Tmp={'✓' if r.has_temporal else '—'} · Fin={fin_lbl}"
                )

    fig_inv = go.Figure(
        go.Heatmap(
            z=z_inv,
            x=ym_cols,
            y=[SVC_LABEL[s] for s in SERVICES],
            zmin=1,
            zmax=3,
            colorscale=[[0.0, "#EF4444"], [0.5, "#F59E0B"], [1.0, "#22C55E"]],
            showscale=False,
            xgap=3,
            ygap=3,
            hovertext=hov_inv,
            hovertemplate="%{hovertext}<extra></extra>",
        )
    )
    fig_inv.update_layout(
        height=210,
        margin={"l": 10, "r": 10, "t": 12, "b": 28},
        xaxis={"tickangle": -35},
        yaxis={"autorange": "reversed"},
        plot_bgcolor="rgba(0,0,0,0)",
        paper_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_inv, width="stretch")


# ---------------------------------------------------------------------------
# Row 4 (4 Full-Width Tabs) — Detailed Engineering Reports
# ---------------------------------------------------------------------------
st.markdown("---")
tab_b, tab_s, tab_g, tab_a = st.tabs(
    [
        "🥉 Bronze Report",
        "🥈 Silver Report",
        "🥇 Gold Report",
        "🔄 Airflow & Logs",
    ]
)

with tab_b:
    if b_filt.empty:
        st.info("No Bronze trip Parquet files found in MinIO for the selected year.")
    else:
        bc1, bc2 = st.columns(2, gap="medium")
        with bc1:
            b_by_svc = (
                b_filt.groupby("service_code", as_index=False)["size_mb"]
                .sum()
                .sort_values("size_mb", ascending=False)
            )
            fig_bs = go.Figure(
                go.Bar(
                    x=[SVC_LABEL.get(s, s) for s in b_by_svc["service_code"]],
                    y=b_by_svc["size_mb"] / 1024.0,
                    marker_color=[SVC_COLOR.get(s, "#64748B") for s in b_by_svc["service_code"]],
                    text=[f"{v/1024:.2f} GB" for v in b_by_svc["size_mb"]],
                    textposition="outside",
                    hovertemplate="<b>%{x}</b><br>%{y:.2f} GB<extra></extra>",
                )
            )
            fig_bs.update_layout(
                title="Bronze Storage by Service (GB)",
                height=260,
                margin={"l": 10, "r": 10, "t": 36, "b": 16},
                yaxis={"title": "GB", "gridcolor": "rgba(148,163,184,0.22)"},
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
            )
            st.plotly_chart(fig_bs, width="stretch")

        with bc2:
            b_by_mo = (
                b_filt.groupby("year_month", as_index=False)["size_mb"]
                .sum()
                .sort_values("year_month")
            )
            fig_bm = go.Figure(
                go.Bar(
                    x=b_by_mo["year_month"],
                    y=b_by_mo["size_mb"],
                    marker_color="#92400E",
                    hovertemplate="<b>%{x}</b><br>%{y:,.1f} MB<extra></extra>",
                )
            )
            fig_bm.update_layout(
                title="Monthly Bronze Volume (MB)",
                height=260,
                margin={"l": 10, "r": 10, "t": 36, "b": 28},
                xaxis={"tickangle": -35},
                yaxis={"title": "MB", "gridcolor": "rgba(148,163,184,0.22)"},
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
            )
            st.plotly_chart(fig_bm, width="stretch")

        search_q = st.text_input(
            "Search Bronze Files (service, YYYY-MM, or filename)",
            value="",
            key="p5_live_b_search",
        )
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
            hide_index=True,
            width="stretch",
            height=260,
        )
        st.caption(
            f"Reference prefix (`bronze/reference/`): **{minio_data['reference_files']}** object(s), "
            f"**{minio_data['reference_mb']:.3f} MB** (`taxi_zone_lookup.csv`)."
        )

with tab_s:
    st.markdown("**Silver Delta Lake Table Health (`_delta_log` tracked separately from Parquet data)**")
    if silver_health_df.empty:
        st.info("No Silver Delta tables found in MinIO.")
    else:
        elig_by_svc = (
            i_filt.groupby("service_code", as_index=False)["eligible_rows"].sum()
            if not i_filt.empty
            else pd.DataFrame(columns=["service_code", "eligible_rows"])
        )
        sh = silver_health_df.merge(elig_by_svc, on="service_code", how="left")
        sh["eligible_rows"] = sh["eligible_rows"].fillna(0)
        sh_disp = pd.DataFrame(
            {
                "table_name": sh["table_name"],
                "parquet_files": sh["parquet_files"],
                "delta_log_files": sh["delta_log_files"],
                "delta_log_mb": sh["delta_log_mb"],
                "avg_file_mb": sh["avg_file_mb"],
                "total_size_gb": sh["total_size_gb"],
                "eligible_rows": sh["eligible_rows"].map(fmt_int),
            }
        )
        st.dataframe(sh_disp, hide_index=True, width="stretch")
        if year_filter != "All":
            st.caption(
                f"Parquet file counts & GB above show full MinIO Delta table totals; "
                f"`eligible_rows` is filtered to **{year_filter}**. "
                f"Per-year Parquet total for {year_filter}: **{silver_gb:.2f} GB**."
            )

    if not meta_tables_df.empty:
        st.caption(
            "Silver control & quarantine Delta tables: "
            + " · ".join(
                f"`{r.table_name}` ({r.parquet_files} parquet, {r.delta_log_files} log, {r.size_mb:.2f} MB)"
                for r in meta_tables_df.itertuples(index=False)
            )
        )

    st.markdown("**Bronze → Silver Quarantine Report (by Service & Year)**")
    q_src = i_filt[i_filt["has_silver"]].copy() if not i_filt.empty else pd.DataFrame()
    if q_src.empty:
        st.info("No Silver partitions audited for the selected year.")
    else:
        q_tbl = q_src.groupby(["year", "service_code"], as_index=False)[
            ["source_rows", "bad_pickup_rows", "outside_month_rows", "void_rows", "eligible_rows"]
        ].sum()
        q_tbl["retention_pct"] = (
            100.0 * q_tbl["eligible_rows"] / q_tbl["source_rows"].replace(0, np.nan)
        ).map(lambda v: f"{v:.4f}%" if pd.notna(v) else "—")
        st.dataframe(q_tbl.sort_values(["year", "service_code"]), hide_index=True, width="stretch")

with tab_g:
    if pg_gold_df.empty:
        st.info("No `gold.*` objects found in PostgreSQL `nyc_mobility`.")
    else:
        gl, gr = st.columns([0.52, 0.48], gap="medium")
        with gl:
            pg_sorted = pg_gold_df.sort_values("total_mb", ascending=True)
            fig_pg = go.Figure()
            fig_pg.add_trace(
                go.Bar(
                    name="Data MB",
                    y=pg_sorted["object_name"],
                    x=pg_sorted["data_mb"],
                    orientation="h",
                    marker_color="#3B82F6",
                    hovertemplate="<b>%{y}</b><br>Data: %{x:.2f} MB<extra></extra>",
                )
            )
            fig_pg.add_trace(
                go.Bar(
                    name="Index MB",
                    y=pg_sorted["object_name"],
                    x=pg_sorted["index_mb"],
                    orientation="h",
                    marker_color="#F59E0B",
                    hovertemplate="<b>%{y}</b><br>Index: %{x:.2f} MB<extra></extra>",
                )
            )
            fig_pg.update_layout(
                barmode="stack",
                title="PostgreSQL gold.* Storage (Data vs. Index MB)",
                height=380,
                margin={"l": 10, "r": 10, "t": 38, "b": 16},
                xaxis={"title": "MB", "gridcolor": "rgba(148,163,184,0.22)"},
                legend={"orientation": "h", "yanchor": "bottom", "y": 1.01, "xanchor": "left", "x": 0},
                plot_bgcolor="rgba(0,0,0,0)",
                paper_bgcolor="rgba(0,0,0,0)",
            )
            st.plotly_chart(fig_pg, width="stretch")

        with gr:
            st.markdown("**PostgreSQL `gold.*` Storage Breakdown (`pg_class`)**")
            st.dataframe(
                pg_gold_df[["object_name", "kind", "approx_rows", "data_mb", "index_mb", "total_mb"]],
                hide_index=True,
                width="stretch",
                height=340,
            )

    st.markdown("**4-Mart Release Status Matrix & Last `processed_at` Timestamp**")
    if m_filt.empty:
        st.info("No Gold coverage records found for the selected year.")
    else:
        st.dataframe(
            m_filt[
                [
                    "year_month",
                    "Market",
                    "Market_ts",
                    "Geo",
                    "Geo_ts",
                    "Temporal",
                    "Temporal_ts",
                    "Financial",
                    "Financial_ts",
                ]
            ].sort_values("year_month", ascending=False),
            hide_index=True,
            width="stretch",
            height=260,
        )

with tab_a:
    if not af_data["ok"]:
        st.warning(f"Airflow metadata DB unreachable: {af_data['error']}", icon="⚠️")
        st.markdown("**DAG Files Found in `dags/`**")
        st.dataframe(af_data["disk_dags_df"][["dag_id", "file_loc"]], hide_index=True, width="stretch")
    else:
        dags_df = af_data["dags_df"]
        dag_runs_df = af_data["dag_runs_df"]
        ti_df = af_data["task_instances_df"]

        paused_cnt = int(dags_df["is_paused"].fillna(False).sum()) if "is_paused" in dags_df.columns else 0
        active_cnt = len(dags_df) - paused_cnt
        tot_runs = len(dag_runs_df)
        ok_runs = int((dag_runs_df["state"] == "success").sum()) if tot_runs else 0
        fail_runs = int((dag_runs_df["state"] == "failed").sum()) if tot_runs else 0
        avg_dur = float(dag_runs_df["duration_sec"].mean()) if tot_runs else 0.0

        a1, a2, a3, a4 = st.columns(4)
        a1.metric("Registered DAGs", str(len(dags_df)), f"{active_cnt} active · {paused_cnt} paused", delta_color="off")
        a2.metric("Recent Runs", str(tot_runs), f"{ok_runs} success · {fail_runs} failed", delta_color="off")
        a3.metric(
            "Success Rate %",
            f"{(100.0 * ok_runs / tot_runs):.1f}%" if tot_runs else "—",
            "Last 50 runs",
            delta_color="off",
        )
        a4.metric("Avg Duration", f"{avg_dur:.0f}s", f"{avg_dur / 60:.1f} min", delta_color="off")

        st.markdown("**Registered DAGs**")
        st.dataframe(dags_df, hide_index=True, width="stretch")

        if dag_runs_df.empty:
            st.info("No DAG runs recorded in Airflow yet. Trigger a run at http://localhost:8080.")
        else:
            st.markdown("**Recent DAG Runs**")
            st.dataframe(dag_runs_df, hide_index=True, width="stretch")

            st.markdown("**Task Duration & Live Log Viewer**")
            lc1, lc2, lc3 = st.columns(3)
            dag_opts = dag_runs_df["dag_id"].unique().tolist()
            with lc1:
                sel_dag = st.selectbox("DAG", options=dag_opts, key="p5_live_af_dag")
            run_opts = dag_runs_df[dag_runs_df["dag_id"] == sel_dag]["run_id"].tolist()
            with lc2:
                sel_run = st.selectbox("Run ID", options=run_opts, key="p5_live_af_run")
            ti_sub = ti_df[(ti_df["dag_id"] == sel_dag) & (ti_df["run_id"] == sel_run)]
            task_opts = ti_sub["task_id"].tolist()
            with lc3:
                sel_task = st.selectbox("Task ID", options=task_opts, key="p5_live_af_task")

            if not ti_sub.empty:
                def _bar_color(state: str) -> str:
                    if state == "success":
                        return "#22C55E"
                    if state == "failed":
                        return "#EF4444"
                    if state == "skipped":
                        return "#EC4899"
                    return "#94A3B8"

                fig_ti = go.Figure(
                    go.Bar(
                        x=ti_sub["task_id"],
                        y=ti_sub["duration_sec"],
                        marker_color=[_bar_color(s) for s in ti_sub["state"]],
                        text=[f"{d:.0f}s" if s != "skipped" else "skip" for d, s in zip(ti_sub["duration_sec"], ti_sub["state"])],
                        textposition="outside",
                        customdata=ti_sub["state"],
                        hovertemplate="<b>%{x}</b><br>State: %{customdata}<br>Duration: %{y:.1f}s<extra></extra>",
                    )
                )
                fig_ti.update_layout(
                    title=f"Task Durations — {sel_run}",
                    height=245,
                    margin={"l": 10, "r": 10, "t": 34, "b": 28},
                    yaxis={"title": "Seconds", "gridcolor": "rgba(148,163,184,0.22)"},
                    plot_bgcolor="rgba(0,0,0,0)",
                    paper_bgcolor="rgba(0,0,0,0)",
                )
                st.plotly_chart(fig_ti, width="stretch")

                if sel_task:
                    sel_row = ti_sub[ti_sub["task_id"] == sel_task].iloc[0]
                    rel_path, log_text = read_airflow_task_log(
                        dag_id=sel_dag,
                        run_id=sel_run,
                        task_id=sel_task,
                        try_number=int(sel_row["try_number"]),
                        tail_lines=200,
                    )
                    with st.container(border=True):
                        st.caption(f"Live log tail (state: `{sel_row['state']}`): `{rel_path}`")
                        st.code(log_text, language="log")
