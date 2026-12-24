"""
Live telemetry loader for Page 5: Data Engineering Control Panel.

Connects read-only to:
  1. MinIO S3 API (`bronze/` and `silver/` prefixes, tracking `_delta_log` separately)
  2. PostgreSQL analytics DB (`nyc_mobility.gold.*` storage & 4 `*_coverage` tables)
  3. PostgreSQL Airflow metadata DB (`airflow` DB: `dag`, `dag_run`, `task_instance`)
  4. Local mounted Airflow task log files (`./logs/dag_id=.../attempt=N.log`)
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import boto3
import pandas as pd
import psycopg2
import streamlit as st
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env", override=False)

SERVICES = ("YELLOW", "GREEN", "FHV", "HVFHV")
SILVER_TABLE_MAP = {
    "YELLOW": "yellow_trips",
    "GREEN": "green_trips",
    "FHV": "fhv_trips",
    "HVFHV": "hvfhv_trips",
}
SILVER_META_TABLES = ("file_control", "quarantine_trips")

_BRONZE_TRIP_RE = re.compile(
    r"^bronze/trips/vehicle_type=(yellow|green|fhv|hvfhv)/year_month=(\d{4}-\d{2})/([^/]+)$"
)
_SILVER_TRIP_RE = re.compile(
    r"^silver/(yellow_trips|green_trips|fhv_trips|hvfhv_trips)/(.+)$"
)
_SILVER_YM_RE = re.compile(r"year_month=(\d{4}-\d{2})")
_SILVER_META_RE = re.compile(r"^silver/(file_control|quarantine_trips)/(.+)$")


def _resolve_minio_endpoint() -> str:
    """Resolve MinIO endpoint for host execution (rewrites Docker-only 'minio' hostname)."""
    explicit = os.getenv("HOST_MINIO_ENDPOINT")
    if explicit:
        return explicit
    endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    return endpoint.replace("://minio:", "://localhost:")


def _get_minio_bucket() -> str:
    return os.getenv("MINIO_BUCKET", "nyc-tlc")


def _get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=_resolve_minio_endpoint(),
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        config=Config(connect_timeout=3, read_timeout=10, retries={"max_attempts": 1}),
    )


def _get_pg_conn(dbname: str, user_env: str, pass_env: str, host_env: str, port_env: str):
    return psycopg2.connect(
        host=os.getenv(host_env, os.getenv("ANALYTICS_PG_HOST", "localhost")),
        port=int(os.getenv(port_env, os.getenv("ANALYTICS_PG_PORT", "5432"))),
        dbname=dbname,
        user=os.getenv(user_env, os.getenv("POSTGRES_USER", "airflow")),
        password=os.getenv(pass_env, os.getenv("POSTGRES_PASSWORD", "airflow")),
        connect_timeout=3,
    )


def _get_gold_conn():
    return _get_pg_conn(
        dbname=os.getenv("ANALYTICS_PG_DB", "nyc_mobility"),
        user_env="ANALYTICS_PG_USER",
        pass_env="ANALYTICS_PG_PASSWORD",
        host_env="ANALYTICS_PG_HOST",
        port_env="ANALYTICS_PG_PORT",
    )


def _get_airflow_conn():
    return _get_pg_conn(
        dbname=os.getenv("AIRFLOW_PG_DB", os.getenv("POSTGRES_DB", "airflow")),
        user_env="AIRFLOW_PG_USER",
        pass_env="AIRFLOW_PG_PASSWORD",
        host_env="AIRFLOW_PG_HOST",
        port_env="AIRFLOW_PG_PORT",
    )


def _query_df(conn_fn, sql: str, params: tuple | None = None) -> pd.DataFrame:
    conn = conn_fn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


def _list_dag_files_on_disk() -> pd.DataFrame:
    dags_dir = PROJECT_ROOT / "dags"
    if not dags_dir.exists():
        return pd.DataFrame(columns=["dag_id", "schedule", "is_paused", "file_loc"])
    rows = []
    for f in sorted(dags_dir.glob("*.py")):
        if f.name.startswith("__"):
            continue
        rows.append(
            {
                "dag_id": f.stem,
                "schedule": "—",
                "is_paused": None,
                "file_loc": f"dags/{f.name}",
            }
        )
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# 1. Live Infrastructure Connectivity
# ---------------------------------------------------------------------------
@st.cache_data(ttl=30)
def get_service_health() -> dict[str, dict[str, Any]]:
    health: dict[str, dict[str, Any]] = {}

    # MinIO
    try:
        bucket = _get_minio_bucket()
        _get_s3_client().head_bucket(Bucket=bucket)
        health["minio"] = {"ok": True, "detail": f"{_resolve_minio_endpoint()} / {bucket}"}
    except Exception as exc:
        health["minio"] = {"ok": False, "detail": str(exc)[:140]}

    # Postgres Gold
    try:
        df = _query_df(_get_gold_conn, "SELECT COUNT(*) AS n FROM gold.dim_service;")
        health["postgres_gold"] = {"ok": True, "detail": f"nyc_mobility ({int(df.loc[0, 'n'])} services)"}
    except Exception as exc:
        health["postgres_gold"] = {"ok": False, "detail": str(exc)[:140]}

    # Airflow Metadata DB
    try:
        df = _query_df(_get_airflow_conn, "SELECT COUNT(*) AS n FROM dag;")
        health["airflow"] = {"ok": True, "detail": f"airflow DB ({int(df.loc[0, 'n'])} DAGs)"}
    except Exception as exc:
        health["airflow"] = {"ok": False, "detail": str(exc)[:140]}

    return health


# ---------------------------------------------------------------------------
# 2. MinIO Bronze & Silver Physical Footprint Scan
# ---------------------------------------------------------------------------
@st.cache_data(ttl=300)
def scan_minio_bronze_and_silver() -> dict[str, Any]:
    """
    Single paginated S3 scan of `nyc-tlc` measuring:
      - Every raw Parquet file under `bronze/trips/` (+ reference file summary)
      - Exact Silver Delta `.parquet` files vs `_delta_log/` metadata per service
      - Exact per-(service, year) Silver Parquet bytes for accurate year filtering
      - Metadata tables (`silver/file_control`, `silver/quarantine_trips`)
    """
    empty_bronze = pd.DataFrame(
        columns=["service_code", "year", "year_month", "file_name", "s3_key", "size_mb", "last_modified"]
    )
    empty_silver = pd.DataFrame(
        columns=[
            "service_code",
            "table_name",
            "parquet_files",
            "delta_log_files",
            "delta_log_mb",
            "total_size_gb",
            "avg_file_mb",
        ]
    )
    empty_silver_yr = pd.DataFrame(columns=["service_code", "year", "parquet_files", "size_gb"])
    empty_meta = pd.DataFrame(columns=["table_name", "parquet_files", "delta_log_files", "size_mb"])

    try:
        s3 = _get_s3_client()
        bucket = _get_minio_bucket()
        paginator = s3.get_paginator("list_objects_v2")

        bronze_rows = []
        ref_count = 0
        ref_bytes = 0

        tbl_to_svc = {v: k for k, v in SILVER_TABLE_MAP.items()}
        silver_stats = {
            svc: {"pq_files": 0, "pq_bytes": 0, "log_files": 0, "log_bytes": 0}
            for svc in SERVICES
        }
        silver_yr_bytes: dict[tuple[str, int], list[int]] = {}
        meta_stats = {
            tbl: {"pq_files": 0, "pq_bytes": 0, "log_files": 0, "log_bytes": 0}
            for tbl in SILVER_META_TABLES
        }

        for page in paginator.paginate(Bucket=bucket):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                size = int(obj.get("Size", 0))
                lm = obj.get("LastModified")
                lm_str = lm.strftime("%Y-%m-%d %H:%M UTC") if lm else "—"

                if key.startswith("bronze/reference/"):
                    ref_count += 1
                    ref_bytes += size
                    continue

                m_b = _BRONZE_TRIP_RE.match(key)
                if m_b:
                    veh, ym, fname = m_b.groups()
                    bronze_rows.append(
                        {
                            "service_code": veh.upper(),
                            "year": int(ym[:4]),
                            "year_month": ym,
                            "file_name": fname,
                            "s3_key": key,
                            "size_mb": round(size / 1_048_576.0, 2),
                            "last_modified": lm_str,
                        }
                    )
                    continue

                m_s = _SILVER_TRIP_RE.match(key)
                if m_s:
                    tbl, rest = m_s.groups()
                    svc = tbl_to_svc[tbl]
                    if rest.startswith("_delta_log/"):
                        silver_stats[svc]["log_files"] += 1
                        silver_stats[svc]["log_bytes"] += size
                    elif key.lower().endswith(".parquet"):
                        silver_stats[svc]["pq_files"] += 1
                        silver_stats[svc]["pq_bytes"] += size
                        m_ym = _SILVER_YM_RE.search(rest)
                        if m_ym:
                            yk = (svc, int(m_ym.group(1)[:4]))
                            if yk not in silver_yr_bytes:
                                silver_yr_bytes[yk] = [0, 0]
                            silver_yr_bytes[yk][0] += 1
                            silver_yr_bytes[yk][1] += size
                    continue

                m_m = _SILVER_META_RE.match(key)
                if m_m:
                    tbl, rest = m_m.groups()
                    if rest.startswith("_delta_log/"):
                        meta_stats[tbl]["log_files"] += 1
                        meta_stats[tbl]["log_bytes"] += size
                    elif key.lower().endswith(".parquet"):
                        meta_stats[tbl]["pq_files"] += 1
                        meta_stats[tbl]["pq_bytes"] += size

        bronze_df = pd.DataFrame(bronze_rows) if bronze_rows else empty_bronze

        silver_rows = []
        for svc in ("HVFHV", "YELLOW", "FHV", "GREEN"):
            st_d = silver_stats[svc]
            pq_files = st_d["pq_files"]
            pq_mb = st_d["pq_bytes"] / 1_048_576.0
            silver_rows.append(
                {
                    "service_code": svc,
                    "table_name": f"silver/{SILVER_TABLE_MAP[svc]}",
                    "parquet_files": pq_files,
                    "delta_log_files": st_d["log_files"],
                    "delta_log_mb": round(st_d["log_bytes"] / 1_048_576.0, 2),
                    "total_size_gb": round(pq_mb / 1024.0, 2),
                    "avg_file_mb": round(pq_mb / pq_files, 2) if pq_files > 0 else 0.0,
                }
            )
        silver_health_df = pd.DataFrame(silver_rows) if silver_rows else empty_silver

        yr_rows = [
            {
                "service_code": svc,
                "year": yr,
                "parquet_files": cnt,
                "size_gb": b / (1024.0**3),
            }
            for (svc, yr), (cnt, b) in sorted(silver_yr_bytes.items())
        ]
        silver_by_year_df = pd.DataFrame(yr_rows) if yr_rows else empty_silver_yr

        meta_rows = [
            {
                "table_name": f"silver/{tbl}",
                "parquet_files": meta_stats[tbl]["pq_files"],
                "delta_log_files": meta_stats[tbl]["log_files"],
                "size_mb": round(
                    (meta_stats[tbl]["pq_bytes"] + meta_stats[tbl]["log_bytes"]) / 1_048_576.0, 2
                ),
            }
            for tbl in SILVER_META_TABLES
        ]
        meta_tables_df = pd.DataFrame(meta_rows) if meta_rows else empty_meta

        return {
            "ok": True,
            "error": None,
            "bronze_df": bronze_df,
            "silver_health_df": silver_health_df,
            "silver_by_year_df": silver_by_year_df,
            "meta_tables_df": meta_tables_df,
            "reference_files": ref_count,
            "reference_mb": round(ref_bytes / 1_048_576.0, 3),
        }
    except (BotoCoreError, ClientError, Exception) as exc:
        return {
            "ok": False,
            "error": str(exc),
            "bronze_df": empty_bronze,
            "silver_health_df": empty_silver,
            "silver_by_year_df": empty_silver_yr,
            "meta_tables_df": empty_meta,
            "reference_files": 0,
            "reference_mb": 0.0,
        }


# ---------------------------------------------------------------------------
# 3. Bronze → Silver → Gold Coverage & Audit Counts (from gold.*_coverage)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=300)
def load_bronze_silver_gold_counts() -> dict[str, Any]:
    """Read exact row accounting & release status from all 4 `gold.*_coverage` tables."""
    empty_cov = pd.DataFrame(
        columns=[
            "year",
            "year_month",
            "service_code",
            "source_rows",
            "bad_pickup_rows",
            "outside_month_rows",
            "void_rows",
            "eligible_rows",
            "market_status",
            "market_ts",
            "geo_status",
            "geo_ts",
            "temporal_status",
            "temporal_ts",
            "financial_status",
            "financial_ts",
        ]
    )
    empty_mart = pd.DataFrame(
        columns=[
            "year",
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
    )
    try:
        mkt = _query_df(
            _get_gold_conn,
            """
            SELECT source_month AS year_month, service_code,
                   source_rows, bad_pickup_rows, outside_month_rows,
                   void_rows, eligible_rows,
                   status AS market_status, processed_at AS market_ts
            FROM gold.market_coverage
            ORDER BY source_month, service_code;
            """,
        )
        geo = _query_df(
            _get_gold_conn,
            """
            SELECT source_month AS year_month, service_code,
                   status AS geo_status, processed_at AS geo_ts
            FROM gold.geo_coverage;
            """,
        )
        tmp = _query_df(
            _get_gold_conn,
            """
            SELECT source_month AS year_month, service_code,
                   status AS temporal_status, processed_at AS temporal_ts
            FROM gold.temporal_coverage;
            """,
        )
        fin = _query_df(
            _get_gold_conn,
            """
            SELECT source_month AS year_month, service_code,
                   status AS financial_status, processed_at AS financial_ts
            FROM gold.financial_coverage;
            """,
        )

        merged = (
            mkt.merge(geo, on=["year_month", "service_code"], how="outer")
            .merge(tmp, on=["year_month", "service_code"], how="outer")
            .merge(fin, on=["year_month", "service_code"], how="outer")
        )
        if merged.empty:
            return {"ok": True, "error": None, "coverage_df": empty_cov, "mart_df": empty_mart}

        merged["year"] = merged["year_month"].str[:4].astype(int)
        for col in ("source_rows", "bad_pickup_rows", "outside_month_rows", "void_rows", "eligible_rows"):
            merged[col] = merged[col].fillna(0).astype("int64")

        # Build month-level 4-mart release status matrix
        def _agg_mart(sub: pd.DataFrame, status_col: str, ts_col: str, allow_unsupported: bool = False) -> tuple[str, str]:
            vals = sub[status_col].dropna().astype(str).tolist()
            if not vals:
                return "MISSING", "—"
            valid_ok = {"READY", "UNSUPPORTED"} if allow_unsupported else {"READY"}
            if len(vals) >= 4 and all(v in valid_ok for v in vals):
                st_label = "READY"
            elif any(v in valid_ok for v in vals):
                st_label = "PARTIAL"
            else:
                st_label = vals[0]
            ts_series = pd.to_datetime(sub[ts_col], errors="coerce", utc=True).dropna()
            ts_str = ts_series.max().strftime("%Y-%m-%d %H:%M UTC") if not ts_series.empty else "—"
            return st_label, ts_str

        mart_rows = []
        for ym, grp in merged.groupby("year_month", sort=True):
            mkt_s, mkt_t = _agg_mart(grp, "market_status", "market_ts")
            geo_s, geo_t = _agg_mart(grp, "geo_status", "geo_ts")
            tmp_s, tmp_t = _agg_mart(grp, "temporal_status", "temporal_ts")
            fin_s, fin_t = _agg_mart(grp, "financial_status", "financial_ts", allow_unsupported=True)
            mart_rows.append(
                {
                    "year": int(ym[:4]),
                    "year_month": ym,
                    "Market": mkt_s,
                    "Market_ts": mkt_t,
                    "Geo": geo_s,
                    "Geo_ts": geo_t,
                    "Temporal": tmp_s,
                    "Temporal_ts": tmp_t,
                    "Financial": fin_s,
                    "Financial_ts": fin_t,
                }
            )
        mart_df = pd.DataFrame(mart_rows) if mart_rows else empty_mart
        return {"ok": True, "error": None, "coverage_df": merged, "mart_df": mart_df}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "coverage_df": empty_cov, "mart_df": empty_mart}


# ---------------------------------------------------------------------------
# 4. PostgreSQL `gold.*` Physical Storage Footprint (`pg_class`)
# ---------------------------------------------------------------------------
@st.cache_data(ttl=300)
def load_postgres_gold_storage() -> dict[str, Any]:
    empty_df = pd.DataFrame(columns=["object_name", "kind", "approx_rows", "data_mb", "index_mb", "total_mb"])
    try:
        df = _query_df(
            _get_gold_conn,
            """
            SELECT
                'gold.' || c.relname AS object_name,
                c.relkind,
                GREATEST(c.reltuples::bigint, 0) AS approx_rows,
                ROUND(pg_relation_size(c.oid) / 1048576.0, 2)::float8 AS data_mb,
                ROUND(pg_indexes_size(c.oid) / 1048576.0, 2)::float8 AS index_mb,
                ROUND(pg_total_relation_size(c.oid) / 1048576.0, 2)::float8 AS total_mb
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'gold'
              AND c.relkind IN ('r', 'm')
            ORDER BY pg_total_relation_size(c.oid) DESC;
            """,
        )

        def _classify(row) -> str:
            name = str(row["object_name"]).replace("gold.", "")
            if row["relkind"] == "m":
                return "MV"
            if name.startswith("dim_"):
                return "Dim"
            if name.endswith("_coverage"):
                return "Audit"
            return "Table"

        if not df.empty:
            df["kind"] = df.apply(_classify, axis=1)
            df = df[["object_name", "kind", "approx_rows", "data_mb", "index_mb", "total_mb"]]
        return {"ok": True, "error": None, "df": df if not df.empty else empty_df}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "df": empty_df}


# ---------------------------------------------------------------------------
# 5. Airflow Metadata DB Telemetry + Safe Local Log Tail Reader
# ---------------------------------------------------------------------------
@st.cache_data(ttl=60)
def load_airflow_telemetry() -> dict[str, Any]:
    disk_dags = _list_dag_files_on_disk()
    empty_runs = pd.DataFrame(columns=["dag_id", "run_id", "state", "run_type", "start", "duration_sec"])
    empty_ti = pd.DataFrame(columns=["dag_id", "run_id", "task_id", "try_number", "duration_sec", "state"])
    try:
        dags_df = _query_df(
            _get_airflow_conn,
            """
            SELECT
                dag_id,
                COALESCE(schedule_interval, timetable_description, '—') AS schedule,
                is_paused,
                fileloc AS file_loc
            FROM dag
            ORDER BY dag_id;
            """,
        )
        runs_df = _query_df(
            _get_airflow_conn,
            """
            SELECT
                dag_id,
                run_id,
                state,
                run_type,
                TO_CHAR(start_date AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') AS start,
                ROUND(EXTRACT(EPOCH FROM (COALESCE(end_date, NOW()) - start_date))::numeric, 1)::float8 AS duration_sec
            FROM dag_run
            WHERE start_date IS NOT NULL
            ORDER BY start_date DESC
            LIMIT 50;
            """,
        )
        ti_df = _query_df(
            _get_airflow_conn,
            """
            SELECT
                dag_id,
                run_id,
                task_id,
                COALESCE(try_number, 1)::int AS try_number,
                ROUND(COALESCE(duration, 0)::numeric, 1)::float8 AS duration_sec,
                COALESCE(state, 'unknown') AS state,
                start_date
            FROM task_instance
            WHERE run_id IN (
                SELECT run_id FROM dag_run WHERE start_date IS NOT NULL ORDER BY start_date DESC LIMIT 50
            )
            ORDER BY start_date NULLS LAST, task_id;
            """,
        )
        if not ti_df.empty:
            ti_df = ti_df.drop(columns=["start_date"])
        return {
            "ok": True,
            "error": None,
            "dags_df": dags_df if not dags_df.empty else disk_dags,
            "dag_runs_df": runs_df if not runs_df.empty else empty_runs,
            "task_instances_df": ti_df if not ti_df.empty else empty_ti,
            "disk_dags_df": disk_dags,
        }
    except Exception as exc:
        return {
            "ok": False,
            "error": str(exc),
            "dags_df": disk_dags,
            "dag_runs_df": empty_runs,
            "task_instances_df": empty_ti,
            "disk_dags_df": disk_dags,
        }


def read_airflow_task_log(
    dag_id: str,
    run_id: str,
    task_id: str,
    try_number: int = 1,
    tail_lines: int = 200,
) -> tuple[str, str]:
    """
    Safely read the last `tail_lines` lines from Airflow's mounted local log file.
    Returns `(display_rel_path, log_text)`.
    """
    logs_root = (PROJECT_ROOT / "logs").resolve()
    rel = Path(f"dag_id={dag_id}") / f"run_id={run_id}" / f"task_id={task_id}" / f"attempt={max(int(try_number), 1)}.log"
    full_path = (logs_root / rel).resolve()

    if logs_root not in full_path.parents:
        return f"logs/{rel}", "[ERROR] Invalid log path outside ./logs directory."

    if not full_path.exists():
        # Fall back to latest available attempt file if try_number mismatched (e.g. skipped/re-queued)
        task_dir = full_path.parent
        if task_dir.exists():
            attempts = sorted(task_dir.glob("attempt=*.log"))
            if attempts:
                full_path = attempts[-1]
                rel = full_path.relative_to(logs_root)
            else:
                return f"logs/{rel}", "No log file written for this task (typical for skipped or upstream_failed tasks)."
        else:
            return f"logs/{rel}", "No log file found on disk for this task (typical for skipped or upstream_failed tasks)."

    try:
        with full_path.open("r", encoding="utf-8", errors="replace") as fh:
            lines = fh.readlines()
        tail = "".join(lines[-tail_lines:]) if lines else "(Log file is empty.)"
        if len(lines) > tail_lines:
            tail = f"... (showing last {tail_lines} of {len(lines)} lines) ...\n" + tail
        return f"logs/{rel}", tail
    except Exception as exc:
        return f"logs/{rel}", f"[ERROR] Could not read log file: {exc}"
