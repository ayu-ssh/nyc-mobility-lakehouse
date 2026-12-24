# NYC Mobility Lakehouse — System Architecture, Data Flow & Project Proposal

> **Document Purpose:** Formal architectural specification, end-to-end data flow documentation, problem statement, and technical context prepared for **project guide review and team onboarding**.
> All metrics, schemas, ports, and validation gates reflect the live implemented repository (`nyc-mobility-lakehouse`).

---

## 1. Project Context & Executive Summary

New York City's Taxi & Limousine Commission (TLC) publishes monthly trip-level datasets across four distinct mobility services: **Yellow Taxi**, **Green Taxi**, **Standard For-Hire Vehicles (FHV)**, and **High-Volume For-Hire Vehicles (HVFHV — Uber/Lyft)**. Together, these feeds exceed **300 million trips per year** (~616.9M clean trips across `2024–2025`, and **643.5M+** including `2026-01` currently loaded in the warehouse).

This project designs, implements, and automates a **production-style local Medallion Lakehouse** (**Bronze → Silver → Gold**) that transforms raw, heterogeneous Parquet releases into reconciled, sub-second analytical **PostgreSQL star-schema data marts** powering:
- **4 Analytical Dashboards:** Market Landscape, Geographical Landscape, Temporal Landscape, and Financial Landscape.
- **1 Live Data Engineering Control Panel (Page 5):** Real-time MinIO storage scans, row-compression scorecards, quarantine audits, PostgreSQL `pg_class` footprints, and Airflow run/log telemetry.
- **1 Architected Read-Only AI Extension (Page 6, scaffolded):** Safe Text-to-SQL interface (`gold_reader`) governed by defense-in-depth SQL validation.

The entire platform runs on a **single developer laptop** via Docker Compose without cloud billing, demonstrating disciplined distributed-data engineering, strict memory management, automated reconciliation, and honest data storytelling.

---

## 2. Formal Problem Statement

### Background
Urban mobility analysts, transit planners, and city policymakers rely on NYC TLC trip records to track ridership shifts, borough travel imbalances, hourly congestion patterns, driver compensation, and policy impacts such as the **January 5, 2025 Manhattan Congestion Relief Zone (`cbd_congestion_fee`)**. However, analyzing raw TLC data directly creates severe engineering and analytical barriers:

1. **Extreme Volume on Constrained Compute:** Querying 617M–644M raw rows directly inside BI tools or pandas exhausts laptop RAM and yields multi-minute response times.
2. **Schema Drift & Heterogeneity Across Feeds:** Each service uses different column names, casing (`Airport_fee` vs. `airport_fee`, `dropOff_datetime` vs. `dropoff_datetime`), physical types (`bigint` vs. `int` zone IDs), and evolving schemas (`cbd_congestion_fee` added in `2025-01`).
3. **Hidden Real-World Data Quality Traps:** Raw files contain subtle domain anomalies that silently corrupt naive analyses:
   - Out-of-month pickup timestamps and missing timestamps.
   - **Yellow Flex Fare (`payment_type = 0`)** growing from `9.94%` (`2024`) to `23.83%` (`2025`), carrying `NULL` rate codes and `NULL` NYS congestion surcharges.
   - **`VendorID = 7`** producing `0s`-duration trips that are nevertheless real paid rides.
   - **Standard FHV** omitting `~81%` of pickup zone IDs and `100%` of fare/tip fields.
   - **Taxi receipt overlaps** where summing raw fee columns diverges from `total_amount - tip_amount` on `20–88%` of trips.
   - **Daylight Saving Time (DST)** transitions introducing 23-hour / 25-hour days and Spring Forward `02:xx` ghost timestamps.
4. **Lack of Automated Orchestration, Auditability & Observability:** Ad-hoc notebook scripts cannot safely handle TLC's ~2-month publishing lag, partial monthly releases, idempotent re-runs, or transparent verification of row counts from raw file to dashboard chart.

### Problem Statement
> *How can we design an automated, reproducible, and auditable Medallion Lakehouse on commodity local infrastructure that ingests, standardizes, validates, and compresses 600M+ multi-service NYC TLC trip records without losing real trips or distorting domain truth—while delivering fast interactive analytics, end-to-end pipeline observability, and a safe foundation for read-only AI querying?*

---

## 3. Project Objectives & Non-Functional Requirements

| Category | Objective / Target | How the Architecture Achieves It |
| :--- | :--- | :--- |
| **Scalability & Speed** | Sub-second interactive UI queries on 643.5M+ trips | Pre-aggregated, indexed PostgreSQL Gold marts cutting base rows by **97.9%** (`643.5M → 13.5M`) + citywide Materialized View (`73K` rows) |
| **Data Integrity** | Zero unexplained row loss or rounding drift | Hard quarantine (`NULL_PICKUP`, `OUTSIDE_MONTH`, `VOIDED_TRIP`), exact `BIGINT` cents for money, `24+` automated reconciliation gates |
| **Domain Honesty** | Never fabricate missing metrics or distort denominators | `FHV` marked unsupported in Financial Gold, `ALL` kept synthetic at query time, Taxi tipping restricted to `CARD`, DST days flagged and isolated |
| **Automation & Idempotency** | Hands-off monthly ingestion & safe re-runs | Airflow `LocalExecutor` DAG with `ShortCircuitOperator`, MinIO `head_object` skip, Delta `replaceWhere`, and atomic Postgres `COPY` loads |
| **Resource Efficiency** | Stable on a `7.7 GiB` RAM Ubuntu laptop | No Kafka/Redis/Celery; sequential DAG (`max_active_runs=1`), 1 Spark JVM at a time (`driver.memory=2g`), pruned column scans |
| **Observability** | Live visibility into storage, coverage, and run logs | Dedicated Page 5 Control Panel connected read-only to MinIO S3, `nyc_mobility`, `airflow` metadata DB, and `./logs/` |
| **Extensibility & Safety** | Ready for teammates to add an AI chatbot safely | Strict `CHATBOT_DEVELOPMENT_GUIDE.md` contract + least-privilege `gold_reader` role boundary |

---

## 4. Diagram 1 — Full System & Container Architecture

Shows how host processes (VS Code, browsers, Streamlit dashboards) interact with the isolated Docker Compose bridge network, bind-mounted live code directories, and persistent named volumes.

```mermaid
flowchart TB
    EXT["External Source: NYC TLC Open Data (nyc.gov CloudFront Parquet + Zone CSV)"]

    subgraph HOST["Developer Host Machine (Ubuntu 24.04 · 7.7 GiB RAM)"]
        BROWSER["Web Browsers (Analysts & Team Operators)"]
        subgraph ST["Streamlit Analytical & Ops Apps (Host Python)"]
            P1["Page 1: Market (:8502)"]
            P2["Page 2: Geography (:8504)"]
            P3["Page 3: Temporal (:8505)"]
            P4["Page 4: Financial (:8507)"]
            P5["Page 5: DE Control Panel (:8509)"]
            P6["Page 6: AI Chatbot Stub (:8506)"]
        end
        subgraph MOUNTS["Live Bind-Mounted Workspace Folders"]
            M_DAGS["./dags/"]
            M_SRC["./src/"]
            M_LOGS["./logs/"]
        end
    end

    subgraph DOCKER["Docker Compose Private Network"]
        INIT["nyc_airflow_init (One-Shot DB Migrate & Admin Setup)"]
        WEB["nyc_airflow_webserver (:8080 UI)"]
        SCHED["nyc_airflow_scheduler (LocalExecutor + Java 17 + PySpark 3.5.3 + Delta 3.2.1)"]
        MINIO["nyc_minio (:9000 S3 API / :9001 Console)"]
        PG["nyc_postgres (:5432 PostgreSQL 16)"]
        subgraph VOLS["Persistent Named Volumes"]
            V_MINIO[("minio_data (Bucket: nyc-tlc)")]
            V_PG[("postgres_data (DBs: nyc_mobility & airflow)")]
        end
    end

    EXT -->|"HTTPS 8 MB Streaming"| SCHED
    INIT -.->|"Completes before start"| WEB
    INIT -.->|"Completes before start"| SCHED
    WEB -->|"Read/Write Metadata"| PG
    SCHED -->|"Read/Write Metadata"| PG
    SCHED -->|"S3A Read/Write (minio:9000)"| MINIO
    SCHED -->|"COPY Atomic Load (postgres:5432)"| PG
    MINIO --- V_MINIO
    PG --- V_PG

    M_DAGS -.->|"Bind Mount"| WEB
    M_DAGS -.->|"Bind Mount"| SCHED
    M_SRC -.->|"Bind Mount"| SCHED
    M_LOGS -.->|"Bind Mount"| WEB
    M_LOGS -.->|"Bind Mount"| SCHED

    P1 & P2 & P3 & P4 -->|"SELECT (localhost:5432 nyc_mobility)"| PG
    P5 -->|"S3 List (localhost:9000)"| MINIO
    P5 -->|"pg_class + coverage + airflow DB"| PG
    P5 -->|"Tail .log files"| M_LOGS
    P6 -.->|"Planned: gold_reader SELECT only"| PG

    BROWSER --> P1 & P2 & P3 & P4 & P5 & P6
    BROWSER -->|"http://localhost:8080"| WEB
    BROWSER -->|"http://localhost:9001"| MINIO
```

---

## 5. Diagram 2 — End-to-End Medallion Data Flow Diagram (DFD)

Traces every byte from official monthly Parquet downloads through Bronze storage, Silver standardization and quarantine, four specialized Gold analytical marts, and serving/observability consumers.

```mermaid
flowchart LR
    subgraph SRC["Source Feeds"]
        TLC_Y["Yellow Taxi"]
        TLC_G["Green Taxi"]
        TLC_F["Standard FHV"]
        TLC_H["HVFHV (Uber/Lyft)"]
        TLC_Z["taxi_zone_lookup.csv"]
    end

    subgraph BRONZE["Bronze Layer (MinIO S3 · 13.95 GB · 103 Trip Files)"]
        B_REF["bronze/reference/taxi_zone_lookup.csv"]
        B_TRIPS["bronze/trips/vehicle_type=.../year_month=YYYY-MM/*.parquet"]
    end

    subgraph SILVER["Silver Layer (Delta Lake · 18.44 GB · 643.5M Clean Rows)"]
        S_JOB["PySpark build_silver.py (Schema Map, UTC Wall-Clock, 3 Hard Rules)"]
        S_TABLES["silver/yellow|green|fhv|hvfhv_trips"]
        S_QUAR["silver/quarantine_trips (1,075 Outside-Month Rows)"]
        S_CTRL["silver/file_control (Source == Bad + Out + Void + Eligible)"]
    end

    subgraph GOLD["Gold Layer (PostgreSQL nyc_mobility.gold · 1.44 GB)"]
        G_MKT["Market Mart (fact_market_daily + market_coverage)"]
        G_GEO["Geography Mart (fact_geo_monthly + geo_coverage)"]
        G_TMP["Temporal Mart (fact_temporal_hourly + mv_temporal_hourly_city)"]
        G_FIN["Financial Mart (fact_financial_monthly + fact_financial_bins)"]
    end

    subgraph SERVE["Serving & Observability"]
        UI_1["Page 1: Market"]
        UI_2["Page 2: Geography"]
        UI_3["Page 3: Temporal"]
        UI_4["Page 4: Financial"]
        UI_5["Page 5: DE Control Panel"]
        UI_6["Page 6: AI Assistant (Planned)"]
    end

    TLC_Z --> B_REF
    TLC_Y & TLC_G & TLC_F & TLC_H -->|"catalog_discovery + download_tlc"| B_TRIPS
    B_TRIPS --> S_JOB
    S_JOB -->|"Eligible Rows"| S_TABLES
    S_JOB -->|"Rejected Rows"| S_QUAR
    S_JOB -->|"Row & Day Audit"| S_CTRL

    S_CTRL -->|"All-4-Services READY Gate"| G_MKT
    S_TABLES -->|"Pruned: pickup_date"| G_MKT
    S_TABLES & B_REF -->|"Pruned: pu/do_location_id"| G_GEO
    S_TABLES -->|"Pruned: date, ts, pu_loc"| G_TMP
    S_TABLES -->|"Pruned: money, flags, dist, dur"| G_FIN

    G_MKT --> UI_1
    G_GEO --> UI_2
    G_TMP --> UI_3
    G_FIN --> UI_4
    B_TRIPS & S_TABLES & S_CTRL & G_MKT & G_GEO & G_TMP & G_FIN --> UI_5
    G_MKT & G_GEO & G_TMP & G_FIN -.->|"Read-Only gold_reader"| UI_6
```

---

## 6. Diagram 3 — Monthly Airflow Orchestration Sequence (`nyc_tlc_monthly_etl`)

Illustrates the strictly sequential execution of all 8 tasks inside `dags/nyc_tlc_monthly_etl.py` (`schedule="0 6 10 * *"`, `max_active_runs=1`, `catchup=False`), including the `ShortCircuitOperator` guard that safely skips incomplete TLC releases (as verified live on `2026-10`, where `fhv` was not yet published).

```mermaid
sequenceDiagram
    autonumber
    participant TR as Trigger (Schedule or Param UI)
    participant AF as Airflow Scheduler
    participant DL as download_tlc.py
    participant S3 as MinIO (nyc-tlc)
    participant SC as check_all_4_bronze_files
    participant SP as PySpark (Silver + 4 Gold)
    participant PG as PostgreSQL (nyc_mobility)
    participant UI as Streamlit Dashboards

    TR->>AF: Start run (year_month or data_interval_end - 2 mo)
    AF->>DL: Task 1: ingest_tlc_to_minio_bronze
    DL->>S3: head_object check (fast path skips nyc.gov if complete)
    alt Missing published files
        DL->>S3: Stream 8 MB chunks & upload Parquet
    end
    AF->>SC: Task 2: ShortCircuitOperator check
    SC->>S3: list_objects_v2 across 4 services
    alt Incomplete month (e.g., missing fhv in 2026-10)
        SC-->>AF: Return False (Tasks 3-8 marked SKIPPED cleanly)
    else All 4 Parquet files present
        SC-->>AF: Return True (Continue pipeline)
        AF->>SP: Task 3: build_silver_delta --month YYYY-MM
        SP->>S3: Delta replaceWhere + quarantine + file_control
        AF->>SP: Task 4: build_gold_market --month YYYY-MM
        SP->>PG: Atomic COPY + 6 Gates (Releases market_coverage)
        AF->>SP: Task 5: build_gold_geo --month YYYY-MM
        SP->>PG: Atomic COPY + 6 Gates
        AF->>SP: Task 6: build_gold_temporal --month YYYY-MM
        SP->>PG: Atomic COPY + REFRESH MV + 6 Gates
        AF->>SP: Task 7: build_gold_financial --month YYYY-MM
        SP->>PG: Atomic COPY (BIGINT cents + $0.50 bins) + 4 Gates
        AF->>PG: Task 8: analyze_gold_schema (ANALYZE gold.*)
        UI->>PG: Cached queries refresh within 60s
    end
```

---

## 7. Diagram 4 — Gold Warehouse Star Schema (`nyc_mobility.gold`)

Shows the Kimball conformed dimensions (`dim_date`, `dim_service`, `dim_location`), all four analytical fact layers, the citywide materialized view, the DST-aware calendar view, and the four decoupled `*_coverage` audit tables.

```mermaid
erDiagram
    DIM_SERVICE {
        varchar service_code PK "HVFHV, YELLOW, FHV, GREEN"
        varchar service_name
        varchar service_group "Taxi or For-Hire"
        smallint display_order
    }
    DIM_DATE {
        date pickup_date PK "2023-01-01 to 2027-12-31"
        smallint year_num
        smallint quarter_num
        smallint month_num
        char year_month "YYYY-MM"
        date month_start
    }
    DIM_LOCATION {
        int location_key PK "1..265, -1 MISSING, -2 UNMAPPED"
        int tlc_location_id UK
        varchar borough
        varchar zone_name
        varchar geo_status "NYC_VALID, EWR, UNKNOWN, OUTSIDE_NYC"
        varchar airport_code "JFK, LGA, EWR, NULL"
        boolean is_nyc
    }
    FACT_MARKET_DAILY {
        date pickup_date PK, FK
        varchar service_code PK, FK
        bigint recorded_trips
    }
    FACT_GEO_MONTHLY {
        date month_start PK, FK
        varchar service_code PK, FK
        int pickup_key PK, FK
        int dropoff_key PK, FK
        bigint recorded_trips
    }
    FACT_TEMPORAL_HOURLY {
        date pickup_date PK, FK
        smallint pickup_hour PK "0..23"
        varchar service_code PK, FK
        int pickup_key PK, FK
        bigint recorded_trips
    }
    MV_TEMPORAL_HOURLY_CITY {
        date pickup_date PK
        smallint pickup_hour PK
        varchar service_code PK
        bigint recorded_trips
    }
    FACT_FINANCIAL_MONTHLY {
        date month_start PK, FK
        varchar service_code PK, FK "Excludes FHV"
        varchar pickup_borough PK
        varchar payment_group PK "CARD, CASH, FLEX_EHAIL, IN_APP"
        varchar trip_tier PK
        bigint charge_trips
        bigint pre_tip_cents
        bigint cbd_pos_cents "Jan 5 2025+"
        bigint tip_cents
        bigint pay_cents
    }
    FACT_FINANCIAL_BINS {
        date month_start PK, FK
        varchar service_code PK, FK "Excludes FHV"
        varchar pickup_borough PK
        varchar trip_tier PK
        varchar metric_type PK "PRE_TIP, POS_TIP, DRIVER_PAY"
        int bin_cents PK "Multiples of 50"
        bigint trip_count
    }

    DIM_DATE ||--o{ FACT_MARKET_DAILY : "date"
    DIM_SERVICE ||--o{ FACT_MARKET_DAILY : "service"
    DIM_DATE ||--o{ FACT_GEO_MONTHLY : "month_start"
    DIM_SERVICE ||--o{ FACT_GEO_MONTHLY : "service"
    DIM_LOCATION ||--o{ FACT_GEO_MONTHLY : "pickup_key"
    DIM_LOCATION ||--o{ FACT_GEO_MONTHLY : "dropoff_key"
    DIM_DATE ||--o{ FACT_TEMPORAL_HOURLY : "date"
    DIM_SERVICE ||--o{ FACT_TEMPORAL_HOURLY : "service"
    DIM_LOCATION ||--o{ FACT_TEMPORAL_HOURLY : "pickup_key"
    FACT_TEMPORAL_HOURLY ||..|| MV_TEMPORAL_HOURLY_CITY : "citywide rollup"
    DIM_DATE ||--o{ FACT_FINANCIAL_MONTHLY : "month_start"
    DIM_SERVICE ||--o{ FACT_FINANCIAL_MONTHLY : "service"
    DIM_DATE ||--o{ FACT_FINANCIAL_BINS : "month_start"
    DIM_SERVICE ||--o{ FACT_FINANCIAL_BINS : "service"
```

*Decoupled Audit Tables (never joined into trip volume sums):* `gold.market_coverage`, `gold.geo_coverage`, `gold.temporal_coverage`, and `gold.financial_coverage`. *Calendar View:* `gold.v_temporal_calendar` (auto-computes `iso_weekday`, `day_type`, and `clock_day` DST flag from `America/New_York`).

---

## 8. Diagram 5 — Monthly Partition Lifecycle & Release-Gate State Machine

Explains how a single `(year_month, service_code)` partition progresses from unpublished external data to dashboard-ready Gold data—and what happens when checks fail.

```mermaid
stateDiagram-v2
    [*] --> Unpublished
    Unpublished --> Bronze_Partial : 1 to 3 feeds downloaded
    Bronze_Partial --> Bronze_Partial : ShortCircuit SKIP (wait for missing feed)
    Bronze_Partial --> Bronze_Complete : All 4 Parquet files verified in MinIO
    Unpublished --> Bronze_Complete : All 4 feeds published & ingested

    Bronze_Complete --> Silver_Processing : PySpark build_silver.py
    Silver_Processing --> Silver_Blocked : UNBALANCED or DAY_GAP detected
    Silver_Blocked --> Silver_Processing : Fix & rerun with --force
    Silver_Processing --> Silver_Ready : Row accounting exact & all calendar days present

    Silver_Ready --> Gold_Market_Ready : build_gold_market (6/6 Gates PASS)
    Gold_Market_Ready --> Gold_Downstream : Geo + Temporal + Financial Builders
    Gold_Downstream --> Gold_Blocked : Reconciliation gate failure (tx rolled back)
    Gold_Blocked --> Gold_Downstream : Fix & re-run month
    Gold_Downstream --> Serving_Live : All gates PASS + ANALYZE gold.*
    Serving_Live --> [*]
```

---

## 9. Diagram 6 — Physical Storage Footprint & Compression Summary

Visualizes the **live Page 5 telemetry snapshot** across 25 fully processed months (`2024-01` through `2026-01`, plus 3 partial Bronze files for `2026-10`).

```mermaid
xychart-beta
    title "Physical Storage Footprint by Medallion Layer (GB)"
    x-axis ["Bronze Raw Parquet", "Silver Delta Parquet", "Gold PostgreSQL + Indexes"]
    y-axis "Storage (GB)" 0 --> 20
    bar [13.95, 18.44, 1.44]
```

*Note: Silver is slightly larger on disk than raw Bronze (`18.44 GB` vs. `13.95 GB`) because it stores standardized explicit columns, derived `pickup_date`, and Delta partition files across re-runs without aggressive `VACUUM`. Gold compresses **643.5M** Silver trips into **13.5M** base fact rows (**97.9% reduction**) and **`1.44 GB`** total including PostgreSQL B-tree indexes (**89.7%** smaller than Bronze, **92.2%** smaller than Silver).*

| Gold Mart | Base Fact Table(s) | Live Rows | Compression vs. Silver | Total Size (Data + Indexes) |
| :--- | :--- | ---: | :---: | ---: |
| **Page 1 · Market** | `gold.fact_market_daily` | 3,048 | **211,131× smaller** | 0.42 MB |
| **Page 4 · Financial** | `fact_financial_monthly` + `fact_financial_bins` *(3 mo loaded)* | 65,404 | **9,839× smaller** | 12.09 MB |
| **Page 2 · Geography** | `gold.fact_geo_monthly` | 3,339,386 | **193× smaller** | 347.52 MB |
| **Page 3 · Temporal** | `gold.fact_temporal_hourly` (+ `mv_temporal_hourly_city`) | 10,094,039 (+ 73,135) | **64× smaller** | 1,105.70 MB (+ 5.90 MB MV) |

---

## 10. Diagram 7 — Planned Page 6 (`Ask the Lakehouse`) Read-Only Security Flow

Defense-in-depth architecture documented in [CHATBOT_DEVELOPMENT_GUIDE.md](CHATBOT_DEVELOPMENT_GUIDE.md) so teammates can safely add Text-to-SQL AI querying without risking mutations, slow queries, or hallucinated TLC rules.

```mermaid
flowchart LR
    U["User Natural-Language Question"] --> CTX["schema_context.py (Gold Schema + 6 TLC Honesty Rules)"]
    CTX --> LLM["Lightweight LLM SDK (google-genai or openai)"]
    LLM --> GUARD["sql_guard.py (Single SELECT/WITH, Block DDL/DML, LIMIT 100)"]
    GUARD -->|"Blocked"| ERR["Friendly Refusal + Error Logged"]
    GUARD -->|"Validated SQL"| ROLE["PostgreSQL Role: gold_reader (SELECT only, 5s timeout)"]
    ROLE --> GOLD["nyc_mobility.gold.* ONLY"]
    GOLD --> ANS["Grounded Answer + Optional Chart + SQL Expander"]
```

---

## 11. Data Quality, Honesty Rules & Automated Validation Gates

Every layer executes hard mathematical assertions before releasing a month to dashboards:

| Layer | Validation / Guardrail | Real Finding It Protects Against |
| :--- | :--- | :--- |
| **Bronze Ingestion** | `head_object` idempotency, 8 MB streaming, empty-file check, polite 403/5xx retries | Partial downloads, duplicate uploads, CloudFront rate limits |
| **Silver Delta** | `source == bad_pickup + outside_month + void + eligible`; `observed_days == expected_days` | Dropped valid trips (`VendorID = 7` `0s` rides, Flex Fare `NULL` passengers) |
| **Page 1 Gold (6 Gates)** | Matches Silver `eligible_rows`; shares sum to `100.00%` (`drift <= 1e-12`); waterfall reconciles | Leap-year distortion (`2024`: 366d vs `2025`: 365d), missing gap days |
| **Page 2 Gold (6 Gates)** | 4-way matrix sums to `eligible_rows`; Net Flow sums to `0`; OD matrix == `B` | Standard FHV `18.76%` pickup coverage biasing `D - P` |
| **Page 3 Gold (6 Gates)** | Matches Page 1 daily & Page 2 pickup keys; DST clock-slot audit | Spring Forward `02:xx` ghost rows (`2024-03`: 95; `2025-03`: 100) |
| **Page 4 Gold (4 Gates)** | 5-way accounting == Page 1; `0` fractional-cent rows; CBD strictly `>= 2025-01-05` | `2.05M` Flex Fare non-positive `fare_amount` rows; `20–88%` receipt overlap; `FHV` missing fares |

---

## 12. Technology Stack Justification

| Tool | Role | Why Chosen Over Alternatives |
| :--- | :--- | :--- |
| **MinIO (S3 API)** | Bronze & Silver Object Store | Drop-in local AWS S3 replacement; zero cloud cost, native Spark `s3a://` compatibility |
| **PySpark 3.5.3 + Delta Lake 3.2.1** | ETL & Cleaning Engine | Processes 20M-row monthly HVFHV files cleanly via partitioning, column pruning & ACID `replaceWhere` |
| **PostgreSQL 16** | Gold Star Warehouse + Airflow Meta | Sub-second indexed aggregations, strict `CHECK` constraints, `COPY` bulk speed, Materialized Views |
| **Apache Airflow 2.10.4 (`LocalExecutor`)** | Workflow Orchestration | Industry-standard DAG scheduling, retries, UI `Param` form & logs without Celery/Redis RAM overhead |
| **Streamlit + Plotly** | 5 Interactive Dashboards | Rapid, reproducible Python BI with interactive choropleths, Sankey flows, heatmaps & live telemetry |
| **Intentionally Excluded** | Kafka, Redis, Celery, Vector DBs | Monthly batch data does not need streaming brokers; avoiding overhead keeps the stack reliable on a single laptop |

---

## 13. Current Status, Limitations & Future Roadmap

### Current Status
- **Bronze Ingestion:** `2024-01`–`2026-01` complete + `2026-10` partial (`3/4` feeds, safely gated).
- **Silver Delta Lake:** `2024-01`–`2026-01` complete (**25 months × 4 services = `100/100 READY`**).
- **Gold Marts:** Pages 1, 2, and 3 complete across all **25 months**; Page 4 currently loaded for **`2024-01`, `2025-01`, and `2026-01`** (remaining 22 months ready to backfill incrementally).
- **Dashboards & Automation:** Pages 1–5 live; `nyc_tlc_monthly_etl` active and verified end-to-end; Page 6 scaffolded for teammate handoff.

### Known Limitations & Planned Next Steps
1. **Complete Page 4 Backfill:** Run `build_financial_landscape.py` across the remaining 22 months of `2024–2025` for full multi-year financial comparisons.
2. **Implement Page 6 (`Ask the Lakehouse`):** Teammates implement the 6 scaffolded files under `CHATBOT_DEVELOPMENT_GUIDE.md` rules.
3. **Delta Lake Maintenance:** Add periodic Delta `OPTIMIZE` / `VACUUM` tasks to reclaim overwritten historical Parquet versions in Silver (`18.44 GB` → leaner footprint).
4. **Unified Multipage Navigation & CI/CD:** Optionally combine Pages 1–6 behind a single `st.navigation` router and add automated GitHub Actions linting/unit tests (`sql_guard.py`, reconciliation checks).
5. **Cloud Migration Path:** Because storage uses standard S3 (`s3a://`), serving uses standard PostgreSQL, and orchestration uses Airflow, the architecture maps 1:1 to **AWS S3 + EMR/Glue + RDS PostgreSQL + MWAA** with minimal code changes.
