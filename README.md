# 🚕 NYC Mobility Lakehouse (2024–2025 + Monthly Automation)

An end-to-end **Medallion Lakehouse** and **5-Page Analytics & Observability Platform** processing **643.5M+ NYC TLC trip records** across Yellow Taxi, Green Taxi, Standard FHV, and High-Volume FHV (Uber/Lyft) on a single local Docker stack—delivering fast PostgreSQL dashboard queries with **zero row drift** across all four analytical marts.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3%20%7C%20Delta%20Lake-E25A1C?logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20Gold%20Warehouse-4169E1?logo=postgresql&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-S3%20Object%20Store-C72E49?logo=minio&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10.4%20Orchestration-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-5%20Dashboards-FF4B4B?logo=streamlit&logoColor=white)

---

## 🏗️ Medallion Architecture

```mermaid
flowchart LR
    A["NYC TLC Parquet Feeds<br/>(4 Services · Monthly)"] --> B["🥉 Bronze Layer<br/>MinIO S3 Raw Parquet<br/>(103 files · 13.95 GB)"]
    B -->|PySpark Schema, UTC Wall-Clock<br/>& Void Quarantine| C["🥈 Silver Layer<br/>MinIO Delta Lake<br/>(643.5M clean trips · 18.44 GB)"]
    C -->|Column Pruning &<br/>Purpose-Built Grains| D["🥇 Gold Layer<br/>PostgreSQL Star Marts<br/>(13.5M base rows · 1.44 GB)"]
    D --> E["📊 Pages 1–4<br/>Market · Geo · Temporal · Financial"]
    B & C & D & F["🔄 Airflow Metadata & Logs"] --> G["⚙️ Page 5<br/>Data Engineering Control Panel"]
```

### Core Engineering Design Principles
* **Single Shared Silver Truth:** Silver enforces strict UTC wall-clock preservation, month-boundary quarantine (`OUTSIDE_MONTH`), null-pickup quarantine (`NULL_PICKUP`), and voided taxi quarantine (`payment_type = 6`). Every Gold mart reads pruned Silver Delta columns with **zero Silver rewrites**.
* **Kimball Conformed Dimensions:** All four analytical marts share `gold.dim_date`, `gold.dim_service`, and `gold.dim_location`, with automated reconciliation gates asserting `0` row drift against `gold.fact_market_daily`.
* **Exact Integer Cents & Re-Aggregatable Quantiles:** Financial Gold stores monetary amounts as `BIGINT` cents (verified `0` fractional-cent rows across `574.2M` `2024–2025` supported trips) and uses **`$0.50` price bins** (`gold.fact_financial_bins`) so medians and `Q1–Q3` re-aggregate honestly across any month, borough, or distance tier without scanning raw trips.
* **Atomic Monthly Loads & Release Gates:** Every Gold builder supports incremental `--month YYYY-MM`, commits transactionally via PostgreSQL `COPY`, and gates release status through dedicated `gold.*_coverage` audit tables.
* **End-to-End Airflow Automation:** `dags/nyc_tlc_monthly_etl.py` runs strictly sequentially (`max_active_runs=1`, laptop-RAM safe) with a `ShortCircuitOperator` guarding incomplete TLC releases and an Airflow `Param` UI form (`year_month`) for one-click manual runs.

---

## 📉 Bronze → Silver → Gold Compression (Live Snapshot)

Rather than loading 643.5M raw trip rows into PostgreSQL, each Gold mart aggregates down to the exact grain required by its dashboard—cutting serving row volume by **97.9%** (and up to **211,131×** on individual marts) and reducing physical footprint by **89.7%** vs. Bronze (**92.2%** vs. Silver).

| Layer / Gold Mart | Storage Engine | Target Grain | Live Rows | Compression vs. Silver | Footprint |
| :--- | :--- | :--- | ---: | :---: | :---: |
| **🥉 Bronze (Raw)** | MinIO S3 (Parquet) | Raw TLC files (`2024–2025`: 96 · `2026-01`: 4 · `2026-10`: 3*) | 643,529,173 *(25 mo audited)* | — | **13.95 GB** *(`12.82 GB` 24–25)* |
| **🥈 Silver (Cleaned)** | MinIO S3 (Delta Lake) | 1 row = 1 valid trip (`1,075` quarantined) | 643,528,098 | 1.0× *(system of record)* | **18.44 GB** *(`17.67 GB` 24–25, excl. `_delta_log`)* |
| **🥇 Page 1 · Market** | PostgreSQL (`fact_market_daily`) | `Date × Service` | 3,048 | **211,131× smaller** | **0.42 MB** |
| **🥇 Page 4 · Financial** | PostgreSQL (`monthly` + `$0.50` bins) | `Month × Borough × Tier + Bins` *(3 mo loaded: `2024-01`, `2025-01`, `2026-01`)* | 65,404 | **9,839× smaller** | **12.09 MB** |
| **🥇 Page 2 · Geography** | PostgreSQL (`fact_geo_monthly`) | `Month × Service × OD Zone Pair` | 3,339,386 | **193× smaller** | **347.52 MB** |
| **🥇 Page 3 · Temporal** | PostgreSQL (`fact_temporal_hourly` + MV) | `Date × Hour × Pickup Zone` | 10,094,039 *(+ `73,135` MV)* | **64× smaller** | **1,105.70 MB** *(+ `5.90 MB` MV)* |
| **Total `gold` Schema** | PostgreSQL (`13` tables + MV + indexes) | All facts, dims, MV & audit tables | **13,501,877** base fact rows | **97.9% fewer rows** | **1.44 GB** *(`1,472.22 MB`)* |

*\*`2026-10` currently has 3 of 4 Bronze files (`fhv` not yet published by TLC); Airflow's `ShortCircuitOperator` safely skipped Silver & Gold for that month.*

---

## 🔍 Real-World `2024–2025` Data Findings & Guardrails

Profiling all **574.2M financially supported rows** (`Yellow`, `Green`, `HVFHV`) plus Standard `FHV` uncovered critical real-world TLC behaviors that directly shaped the pipeline:

1. **Jan 5, 2025 NYC Congestion Pricing Launch (`cbd_congestion_fee`):**
   * Verified exact post-launch tariffs of **`$0.75`** on Yellow (`72.2%` incidence, **`$26.18M`** collected) and Green (`9.3%`, `$40.8K`), and **`$1.50`** on HVFHV (`34.3%`, **`$124.17M`** collected).
   * Locked CBD applicability strictly to `pickup_date >= '2025-01-05'` so `2024` reads `N/A`, January 2025 incidence covers `Jan 5–31` only, and stray `Jan 1–4` pre-launch records (`401` Yellow, `1,184` HVFHV) are isolated in audit logs.
2. **Yellow Flex Fare (`payment_type = 0`) Surge (`9.94% → 23.83%`):**
   * Yellow e-hail/Flex Fare trips surged from **`4.09M`** (`9.94%`) in 2024 to **`11.61M`** (`23.83%`) in 2025 (`$22.06` avg pre-tip).
   * Because `2.05M` 2025 Flex Fare rows carry non-positive `fare_amount` while having positive pre-tip totals—and `100%` leave `congestion_surcharge` `NULL`—the pipeline gates charge eligibility on `pre_tip > 0`, protects NYS surcharge denominators via `IS NOT NULL`, and restricts Taxi tipping strictly to **Credit Card (`payment_type = 1`)**.
3. **Taxi Receipt Component Overlap (`20–88%` Gap):**
   * Summing raw Yellow/Green fee columns diverges from `total_amount - tip_amount` on `20–22%` of Card/Cash trips (`+$2.50` / `+$3.25`) and `81–88%` of Flex Fare trips (`-$2.50`). Page 4 displays reconciled bill percentages rather than double-counting overlapping surcharges.
4. **Standard FHV Honesty (Zero Fabricated Data):**
   * Standard FHV omits `~81%` of pickup zone IDs (`18.76%` pickup coverage vs. `81.25%` drop-off coverage in `2024–2025`, rescued via drop-off analysis on Page 2) and reports no fare fields (retained as `UNSUPPORTED` in `gold.financial_coverage`—never assigned `$0` fares).
5. **DST Clock Integrity (`America/New_York`):**
   * Automatically flags all 4 NYC transition dates (`2024-03-10`, `2024-11-03`, `2025-03-09`, `2025-11-02`), keeping them in daily totals for `0` drift while excluding them from Page 3's 24-hour demand profiles and anomaly baselines. Spring Forward `02:xx` ghost timestamps (`2024-03`: `FHV=16`, `HVFHV=79`; `2025-03`: `FHV=15`, `HVFHV=85`) are logged explicitly in `gold.temporal_coverage`.

---

## 🖥️ Application Overview (5 Pages)

| Page | File | Focus & Highlights |
| :--- | :--- | :--- |
| **1. Market Landscape** | `src/dashboard/page1_market_landscape.py` | Citywide volume & market share across all 4 feeds, YoY/QoQ/MoM deltas, waterfall contribution, and sector share shifts. |
| **2. Geography Landscape** | `src/dashboard/page2_geo_landscape.py` | Interactive NYC Taxi Zone/Borough choropleth, Plotly Sankey Service → Geography flow, `5×5` Borough OD Matrix, net flow (complete pairs `B`), and airport hubs (`JFK`/`LGA`/`EWR`). |
| **3. Temporal Landscape** | `src/dashboard/page3_temporal_landscape.py` | Single-fact + `mv_temporal_hourly_city` rollup, DST-aware `7×24` heatmap with Slot Inspector, 4-service hourly overlay, seasonality, and rolling 8-week anomaly calendar. |
| **4. Financial Landscape** | `src/dashboard/page4_financial_landscape.py` | 2-filter, 4-act side-by-side Taxi vs. HVFHV story (TLC Factbook style): Daily Farebox, 4-tier Trip Cost Ladder, bill composition, 2025 CBD shift, Flex Fare & tipping, and HVFHV driver economics. |
| **5. Data Engineering Control Panel** | `src/dashboard/page5_pipeline_health.py` | **Live infrastructure telemetry:** MinIO Bronze/Silver S3 scan, storage funnel, Gold Compression Scorecard (`ProgressColumn`), ingestion inventory matrix, quarantine audit, live Postgres `pg_class` footprint, and Airflow DAG runs + interactive Task Log Viewer. |

> 📸 *Tip: Add screenshots or a short GIF of Page 4 (Financial Landscape) and Page 5 (Data Engineering Control Panel) inside `docs/images/` and embed them here.*

---

## 📂 Project Structure

```text
nyc-mobility-lakehouse/
├── dags/
│   └── nyc_tlc_monthly_etl.py       # 8-task sequential Medallion DAG (with Param UI)
├── sql/
│   ├── init_postgres.sql            # Creates `nyc_mobility` DB on first Postgres boot
│   ├── init_market_landscape.sql    # Page 1 Gold tables & SQL functions
│   ├── init_geo_landscape.sql       # Page 2 Gold tables & SQL functions
│   ├── init_temporal_landscape.sql  # Page 3 Gold fact, MV, DST view & functions
│   └── init_financial_landscape.sql # Page 4 lean 3-table Gold schema (BIGINT cents)
├── src/
│   ├── ingestion/                   # Bronze live URL discovery & streaming to MinIO
│   ├── discovery/                   # One-time raw Bronze column-level profilers
│   ├── spark_jobs/
│   │   ├── spark_session.py         # Reusable PySpark 3.5.3 + Delta + MinIO S3A factory
│   │   ├── silver/                  # Shared Delta Lake cleaning & hard quarantine
│   │   ├── gold/                    # 4 incremental Gold builders + automated gates
│   │   └── diagnostics/             # Read-only Silver financial profiler
│   └── dashboard/
│       ├── db.py                    # Shared PostgreSQL query layer (Pages 1–4)
│       ├── pipeline_telemetry.py    # Live MinIO, Postgres, Airflow & log telemetry
│       └── page{1..5}_*.py          # 5 Streamlit dashboards
├── docker/airflow/                  # Single Dockerfile (Java 17 + PySpark + Delta)
├── docker-compose.yml               # Postgres, MinIO, Airflow (LocalExecutor)
├── project_journal.md               # Step-by-step engineering & rebuild log
└── README.md
```

---

## 🚀 Quick Start

### 1. Start Core Infrastructure
```bash
cp .env.example .env
mkdir -p logs
docker compose up -d
```
* Airflow UI: `http://localhost:8080` (`admin` / `admin`)
* MinIO Console: `http://localhost:9001` (`minioadmin` / `minioadmin`)

### 2. Initialize Gold Mart Schemas in PostgreSQL
`sql/init_postgres.sql` creates the `nyc_mobility` database automatically on first boot. Apply the four Gold DDLs from your host shell:
```bash
for f in sql/init_market_landscape.sql sql/init_geo_landscape.sql sql/init_temporal_landscape.sql sql/init_financial_landscape.sql; do
  docker compose exec -T postgres psql -U airflow -d nyc_mobility < "$f"
done
```

### 3. Run the Medallion Pipeline (CLI or Airflow UI)
**Via Airflow UI (Recommended):** Open `http://localhost:8080` → unpause **`nyc_tlc_monthly_etl`** → click **Play** → enter `year_month` (e.g., `2026-01`) or leave blank for the scheduled 2-month-lag target.

**Or run manually inside `airflow-scheduler`:**
```bash
# Example: 1-month Bronze -> Silver -> 4 Gold Marts (omit --month on Gold builders for full refresh)
docker compose exec -T airflow-scheduler python -m src.ingestion.download_tlc --year-month 2026-01
docker compose exec -T airflow-scheduler python -m src.spark_jobs.silver.build_silver --month 2026-01
docker compose exec -T airflow-scheduler python -m src.spark_jobs.gold.build_market_landscape --month 2026-01
docker compose exec -T airflow-scheduler python -m src.spark_jobs.gold.build_geo_landscape --month 2026-01
docker compose exec -T airflow-scheduler python -m src.spark_jobs.gold.build_temporal_landscape --month 2026-01
docker compose exec -T airflow-scheduler python -m src.spark_jobs.gold.build_financial_landscape --month 2026-01
```

### 4. Launch Dashboards & Control Panel
```bash
streamlit run src/dashboard/page1_market_landscape.py --server.port 8502
streamlit run src/dashboard/page2_geo_landscape.py --server.port 8504
streamlit run src/dashboard/page3_temporal_landscape.py --server.port 8505
streamlit run src/dashboard/page4_financial_landscape.py --server.port 8507
streamlit run src/dashboard/page5_pipeline_health.py --server.port 8509
```

---

## 🛠️ Team Operations & Contributor Manual

### 1. Operating Ports & Credentials Directory

> **Host vs. Docker networking:** From your laptop (VS Code, browser, DBeaver, Streamlit), connect to **`localhost:<port>`**. From Python/Spark scripts running *inside* Airflow containers, use the **Docker service name** (`http://minio:9000`, `postgres:5432`).

| Component | Container / Process | Host URL / Port | Internal Address | Default Credentials | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Apache Airflow UI** | `nyc_airflow_webserver` | `http://localhost:8080` | `airflow-webserver:8080` | `admin` / `admin` | DAG trigger form (`year_month`), schedules, task logs |
| **Airflow Scheduler** | `nyc_airflow_scheduler` | *(no exposed port)* | — | — | Runs `LocalExecutor` tasks, Spark jobs & CLI commands |
| **MinIO S3 API** | `nyc_minio` | `http://localhost:9000` | `http://minio:9000` | `minioadmin` / `minioadmin` | Bucket `nyc-tlc` (`bronze/` & `silver/` prefixes) |
| **MinIO Web Console** | `nyc_minio` | `http://localhost:9001` | — | `minioadmin` / `minioadmin` | Browse raw Parquet, Delta files & `_delta_log/` |
| **PostgreSQL (Gold Marts)** | `nyc_postgres` | `localhost:5432` / DB **`nyc_mobility`** | `postgres:5432` | `airflow` / `airflow` | Schema `gold` (all facts, dims, MV, audit tables) |
| **PostgreSQL (Airflow Meta)** | `nyc_postgres` | `localhost:5432` / DB **`airflow`** | `postgres:5432` | `airflow` / `airflow` | Read-only for Page 5 telemetry (`dag`, `dag_run`, `task_instance`) |
| **Page 1 · Market Dashboard** | Streamlit (host) | `http://localhost:8502` | — | — | Reads `nyc_mobility.gold.market_*` |
| **Page 2 · Geography Dashboard** | Streamlit (host) | `http://localhost:8504` | — | — | Reads `nyc_mobility.gold.geo_*` + `src/dashboard/assets/` |
| **Page 3 · Temporal Dashboard** | Streamlit (host) | `http://localhost:8505` | — | — | Reads `nyc_mobility.gold.temporal_*` & MV |
| **Page 4 · Financial Dashboard** | Streamlit (host) | `http://localhost:8507` | — | — | Reads `nyc_mobility.gold.fact_financial_*` |
| **Page 5 · DE Control Panel** | Streamlit (host) | `http://localhost:8509` | — | — | Live MinIO + Postgres + Airflow + `./logs/` telemetry |

*(Prototype mock dashboards inside `sandbox/` use separate ports when run, such as `8501`, `8503`, `8506`, `8508`, so they never collide with live pages.)*

---

### 2. How to Access & Operate Each Component

#### A. Docker Stack Lifecycle
```bash
docker compose ps -a                   # Check health of all 5 containers
docker compose logs -f airflow-scheduler  # Stream live scheduler & Spark output
docker compose down                    # Safe stop (keeps Postgres & MinIO volumes!)
docker compose up -d                   # Start stack again
docker compose up -d --build           # Rebuild ONLY when Dockerfile or requirements.txt changes
```
> **⚠️ Safety rule:** **Never** run `docker compose down -v` unless you intentionally want to wipe all PostgreSQL databases and MinIO buckets permanently.

#### B. MinIO (Bronze & Silver Storage)
- **Browser:** Open `http://localhost:9001` → bucket **`nyc-tlc`**.
- **Expected layout:**
  - `bronze/reference/taxi_zone_lookup.csv`
  - `bronze/trips/vehicle_type={yellow|green|fhv|hvfhv}/year_month=YYYY-MM/{prefix}_tripdata_YYYY-MM.parquet` *(prefix is `fhvhv` for `hvfhv`)*
  - `silver/{yellow|green|fhv|hvfhv}_trips/year_month=YYYY-MM/*.parquet` + `_delta_log/`
  - `silver/file_control/` (per-month `READY` / `UNBALANCED` / `DAY_GAP` audit Delta table)
  - `silver/quarantine_trips/` (rejected `NULL_PICKUP`, `OUTSIDE_MONTH`, `VOIDED_TRIP` rows)

#### C. PostgreSQL (`nyc_mobility` & `airflow`)
- **CLI shell:**
  ```bash
  docker compose exec postgres psql -U airflow -d nyc_mobility
  ```
- **Useful quick checks inside `psql`:**
  ```sql
  \dt gold.*                                    -- List all Gold tables
  \dm gold.*                                    -- List Materialized Views
  SELECT source_month, service_code, status FROM gold.market_coverage ORDER BY source_month DESC LIMIT 8;
  SELECT source_month, service_code, status FROM gold.financial_coverage ORDER BY source_month DESC LIMIT 8;
  ```
- **GUI client (DBeaver / DataGrip / pgAdmin):** Host `localhost`, Port `5432`, Database `nyc_mobility`, User `airflow`, Password `airflow`.

#### D. Apache Airflow (`nyc_tlc_monthly_etl`)
- **One specific month (UI):** Open `http://localhost:8080` → ensure toggle is **ON (blue)** → click **Play** → enter `year_month` (e.g. `2026-01`) → **Trigger**.
  - Leaving `year_month` blank automatically targets **`data_interval_end - 2 months`** (matching TLC's publishing lag).
- **Multiple specific months (queued sequentially via `max_active_runs=1`):**
  ```bash
  for m in 2024-02 2024-03 2024-04; do
    docker compose exec -T airflow-scheduler \
      airflow dags trigger nyc_tlc_monthly_etl --conf "{\"year_month\": \"$m\"}"
  done
  ```
- **Automatic schedule:** Controlled by line `schedule="0 6 10 * *"` in `dags/nyc_tlc_monthly_etl.py` (10th of each month, 06:00 UTC). Any edit to `dags/` or `src/` is live-mounted—wait ~15–30s for Airflow to re-parse (no container restart needed).
- **Check DAG parse errors:**
  ```bash
  docker compose exec -T airflow-scheduler airflow dags list-import-errors
  ```
- **Inspect task logs:** Click any task square → **Logs** in the Airflow UI, view them inside **Page 5 → Airflow & Logs**, or inspect files directly under `./logs/dag_id=nyc_tlc_monthly_etl/`.

#### E. PySpark Jobs (Direct CLI Inside Container)
Always run Spark jobs inside `airflow-scheduler` (where Java 17, PySpark 3.5.3, Delta Lake 3.2.1, and `/tmp/.ivy2` JAR cache live):
```bash
# Check Python module import or run a single month with --force to rebuild
docker compose exec -T airflow-scheduler python -m src.spark_jobs.silver.build_silver --month 2026-01
docker compose exec -T airflow-scheduler python -m src.spark_jobs.gold.build_financial_landscape --month 2024-02
```

#### F. Streamlit Dashboards (Host Environment)
- Live pages read `.env` automatically (rewriting `http://minio:9000` → `http://localhost:9000` on host inside `pipeline_telemetry.py`).
- Required host packages: `streamlit`, `plotly`, `pandas`, `psycopg2-binary`, `python-dotenv`, `boto3` (for Page 5).
- Data caches refresh automatically (`ttl=60` on Pages 1–4, `ttl=30–300` on Page 5), or click **`🔄 Refresh Telemetry`** on Page 5 after a pipeline run.

---

### 3. Contributor Context & Engineering Conventions

#### Where Things Live (And What Needs a Rebuild)
| If you change... | Container rebuild needed? | How to verify |
| :--- | :---: | :--- |
| `src/` Python code or `dags/*.py` | **No** (bind-mounted live) | Run module CLI / `airflow dags list-import-errors` |
| `sql/init_*.sql` | **No** | Re-apply DDL to `nyc_mobility` with `psql < sql/...` |
| `src/dashboard/*.py` | **No** | Save file & refresh browser (or `AppTest`) |
| `docker/airflow/Dockerfile` or `requirements.txt` | **Yes** | `docker compose up -d --build` |
| `.env` credentials/settings | **Restart** | `docker compose up -d` |

#### Non-Negotiable Data & Architecture Rules
1. **Work bottom-up:** `Bronze → Silver → Gold → Dashboard`. Never put cleaning/business math directly inside Streamlit when it belongs in Silver/Gold SQL.
2. **Protect laptop RAM:** Keep `max_active_runs=1` in Airflow and run **1 Spark JVM at a time** (sequential DAG tasks).
3. **Preserve Silver truth:** Never silently change Silver column contracts or quarantine rules; never drop valid rows like Yellow Flex Fare (`payment_type = 0`), `VendorID = 7` zero-duration trips, or FHV rows with null pickups.
4. **Honesty invariants across Gold & UI:**
   - **Never store synthetic `ALL`** in `gold.dim_service` or fact tables—compute it dynamically at query time.
   - **Standard FHV** remains `UNSUPPORTED` in Page 4 (`gold.financial_coverage`)—never impute `$0` fares.
   - **Money in Financial Gold** is strictly exact integer cents (`BIGINT`); never label `(Pre-Tip - Driver Pay)` as platform profit.
   - **Borough Net Flow** on Page 2 uses strictly complete NYC pairs `B` (`incoming - outgoing`), never `D - P`.
   - **DST transition days** stay in daily totals (`0` drift) and are excluded from Page 3's 24-hour profiles and baselines.
5. **Keep `sandbox/` isolated:** Use `sandbox/` for UI/layout experiments with dummy data—never import `sandbox/` files from production `src/dashboard/`.
6. **Log milestones in `project_journal.md`:** Document schema changes, new files (in build order), rationale, and verified reconciliation gate outputs.

---

## 📚 Data Source
* **NYC Taxi & Limousine Commission (TLC) Trip Record Data** (Yellow, Green, FHV, and HVFHV monthly Parquet releases): [nyc.gov/site/tlc/about/tlc-trip-record-data.page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
