# NYC Mobility Lakehouse — Project Journal

> **Purpose:** A living, step-by-step engineering log of everything built in `nyc-mobility-lakehouse`, why each file exists, **what order to build files in when coding by hand from scratch**, the thought process behind every decision, and the real bugs we hit and fixed along the way.

---

## How to Think About Building a Data Engineering Project (The Golden Build Order)

When building a lakehouse from an empty folder, **never start with dashboards, ML, or transformations**. Build **bottom-up**, proving each layer works before writing the next:

1. **Environment & Secrets** (`.env.example`, `.env`, `.gitignore`) — *Define configuration before any tool reads it.*
2. **Database & Runtime Blueprint** (`sql/init_postgres.sql`, `docker/airflow/requirements.txt`, `docker/airflow/Dockerfile`) — *Define what each service needs before wiring services together.*
3. **Orchestration Wiring** (`docker-compose.yml`) — *Connect Postgres, MinIO, and Airflow over a private network with live folder mounts.*
4. **Bronze Ingestion Layer** (`src/ingestion/catalog_discovery.py` → `src/ingestion/download_tlc.py`) — *Discover URLs first, then stream raw untouched files into MinIO idempotently.*
5. **Automation Wrapper** (`dags/nyc_tlc_monthly_etl.py`) — *Only wrap code in Airflow after the Python script works standalone.*
6. **Compute Connector** (`src/spark_jobs/spark_session.py`) — *Build one reusable Spark + Delta + MinIO (`s3a://`) factory before writing any Spark job.*
7. **Discovery & Profiling** (`src/discovery/profile_pilot_files.py`) — *Inspect real raw data (schemas, nulls, drift, edge cases) BEFORE designing Silver cleaning rules.*
8. *(Upcoming)* Silver cleaning → Gold marts → Postgres warehouse loading → DQ audit logs → Orchestration chaining.

### Why this exact order?
Each layer depends only on the layer directly above it. If something breaks, you isolate the bug immediately (e.g., if `download_tlc.py` fails, you know it's not Airflow's fault because you tested `download_tlc.py` directly first).

---

## High-Level Architecture Mental Model (VS Code → Docker)

Instead of installing Postgres, MinIO, Java 17, Spark, and Airflow directly onto Ubuntu:
- Each **container** is a standalone mini-computer running one service (`postgres`, `minio`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`).
- **Docker Compose** connects them on a private virtual network where containers reach each other by **service name** (`http://minio:9000`, `postgres:5432`).
- **Bind mounts** (`./dags`, `./src`, `./logs`) link your VS Code folder directly into the Airflow containers — **edit in VS Code, hit Save, and Docker sees it immediately without rebuilding**.
- **Named volumes** (`postgres_data`, `minio_data`) persist databases and Parquet files even when containers stop or restart.
- Only **one `Dockerfile`** exists (`docker/airflow/Dockerfile`), and all 3 Airflow containers reuse it via YAML anchor `x-airflow-common`.

```mermaid
flowchart TD
    S1["1. .env.example, .env, .gitignore"] --> S2["2. sql/init_postgres.sql"]
    S2 --> S3["3. docker/airflow/requirements.txt & Dockerfile"]
    S3 --> S4["4. docker-compose.yml & logs/"]
    S4 --> S5["5. src/ingestion/catalog_discovery.py"]
    S5 --> S6["6. src/ingestion/download_tlc.py"]
    S6 --> S7["7. dags/nyc_tlc_monthly_etl.py"]
    S7 --> S8["8. src/spark_jobs/spark_session.py"]
    S8 --> S9["9. src/discovery/profile_pilot_files.py"]
```

---

## Phase 0 — Project Scaffolding & Infrastructure

**Goal:** Stand up Postgres, MinIO (local S3), and Airflow (`LocalExecutor`) cleanly on a laptop (`7.7 GiB` RAM, Ubuntu 24.04) with zero unnecessary overhead (no Kafka, Celery, Redis, or ML libraries).

### Files Created (in exact hand-coding order)

#### 1. `.env.example` & `.env`
- **Why first:** Every other component (`docker-compose.yml`, Postgres, MinIO, Airflow, Python scripts) reads credentials and endpoints from environment variables. Defining them first avoids hardcoding secrets anywhere.
- **Key details to remember when hand-coding:**
  - `AIRFLOW_UID=1000` matches your Linux user (`id -u`), preventing root-owned files inside `./logs`.
  - `MINIO_ENDPOINT=http://minio:9000` uses the **Docker service name** `minio`, not `localhost`, because Python runs *inside* the Airflow container.
  - Always commit `.env.example`, never `.env`.

#### 2. `.gitignore`
- **Why right away:** Prevents accidentally committing secrets (`.env`), runtime logs (`logs/`), Python cache (`__pycache__/`, `.pytest_cache/`), or giant local Parquet files (`*.parquet`).

#### 3. `sql/init_postgres.sql`
- **Why before `docker-compose.yml`:** `docker-compose.yml` mounts this file into `/docker-entrypoint-initdb.d/`, which Postgres automatically executes **only on its very first boot**.
- **Design decision:** Creates a separate `nyc_mobility` database alongside Airflow's default `airflow` database right from day one, so future Gold data marts stay cleanly isolated from Airflow metadata without ever wiping volumes.

#### 4. `docker/airflow/requirements.txt`
- **Why before `Dockerfile`:** `Dockerfile` runs `COPY requirements.txt` and `pip install -r /requirements.txt`.
- **Design decision:** Includes ingestion libs (`boto3`, `requests`, `pyyaml`, `psycopg2-binary`) **plus** `pyspark==3.5.3` and `delta-spark==3.2.1` upfront so we don't have to rebuild the heavy Docker image later when moving to Silver.
- **Pinned versions** keep builds reproducible across machines (avoiding Python version mismatches — notice the host Anaconda is Python `3.14.6`, while the container uses Python `3.11`).

#### 5. `docker/airflow/Dockerfile`
- **Why before `docker-compose.yml`:** Compose references `build: context: ./docker/airflow`.
- **Key details to remember:**
  - Base image: `apache/airflow:2.10.4-python3.11`.
  - Switch to `USER root` only to install `openjdk-17-jre-headless` (required by Spark) and `procps`, cleaning apt lists to keep the image small.
  - Set `JAVA_HOME` and `PATH`.
  - Always switch back to `USER airflow` before running `pip install --no-cache-dir -r /requirements.txt`.

#### 6. `logs/` directory (pre-created on host)
- **Why before `docker compose up`:** If `./logs` doesn't exist when Docker mounts it, Docker daemon creates it owned by `root`, causing Airflow permission errors. Creating it first ensures `ash:ash` (UID/GID `1000`) ownership.

#### 7. `docker-compose.yml`
- **Thought process:**
  - `x-airflow-common` YAML anchor avoids duplicating env vars, build context, volumes, `user`, and `depends_on` across all 3 Airflow services.
  - `LocalExecutor` chosen instead of `CeleryExecutor` to avoid Redis + worker containers (huge RAM savings on a `7.7 GiB` laptop).
  - `AIRFLOW__CORE__LOAD_EXAMPLES: "false"` keeps the Airflow UI clean.
  - `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: "true"` prevents surprise automatic runs the second a DAG appears.
  - `PYTHONPATH: /opt/project` makes `python -m src.ingestion.download_tlc` work from anywhere inside the container because `./src` is mounted at `/opt/project/src`.
  - Healthchecks on `postgres` (`pg_isready`), `minio` (`mc ready local`), and `airflow-webserver` (`curl /health`) + `condition: service_healthy` / `service_completed_successfully` enforce safe boot order.
  - `ports` map host→container: Postgres `5432`, MinIO S3 API `9000`, MinIO Console `9001`, Airflow UI `8080`.

#### 8. Package markers: `src/__init__.py` & `src/ingestion/__init__.py`
- Empty files that make `src` and `src.ingestion` proper Python packages so `python -m src.ingestion.download_tlc` resolves imports cleanly.

---

### Real-World Bugs Hit & How We Solved Them (Phase 0)

| Problem | How We Diagnosed It | Root Cause | Fix |
| :--- | :--- | :--- | :--- |
| `docker: command not found` | Checked `PATH`, `/usr/bin/docker`, `systemctl status docker` | Docker Engine wasn't installed yet on Ubuntu 24.04 | Installed `docker.io` + `docker-compose-v2` and added user to `docker` group |
| `permission denied` on `/var/run/docker.sock` | Checked `id` vs `getent group docker` | `ash` was in `docker` group (`124`), but the current login session predated `usermod` | Activated group via `sg docker` / fresh session (`newgrp docker` or re-login) |
| `pull access denied for minio/minio` | Ran `docker manifest inspect` across candidate registries | Docker Hub removed the public `minio/minio` repository | Verified `cgr.dev/chainguard/minio:latest` works anonymously, confirmed it includes `/usr/bin/mc`, `/usr/bin/minio`, and writable `/data`, then updated the `image:` line in `docker-compose.yml` |
| `airflow-scheduler` & `webserver` crashed with `You need to initialize the database` even though `airflow-init` showed `Exited (0)` | Checked `docker compose logs airflow-init` and inspected `/entrypoint` in the image | Overriding `entrypoint: /bin/bash` skipped Airflow's built-in `/entrypoint` (which creates a passwd entry for arbitrary `AIRFLOW_UID=1000`), causing `KeyError: getpwuid(): uid not found: 1000` — and `a && b \|\| true` masked the failure as exit code `0`! | Removed `entrypoint: /bin/bash` (keeping default `/entrypoint`) and added `set -e` so only `airflow users create ... \|\| true` ignores already-exists errors |

> **Lesson for hand-coding:** Never slap `|| true` onto a chained `a && b || true` command — in Bash, that swallows failures from `a` too. Use `set -e` on separate lines.

---

## Phase 0.5 — Bronze Layer Ingestion & Initial DAG

**Goal:** Pull raw, unmodified NYC TLC Parquet files + `taxi_zone_lookup.csv` into MinIO under clean Hive-partitioned paths, safely and idempotently.

### Files Created (in exact hand-coding order)

#### 9. `src/ingestion/catalog_discovery.py`
- **Why BEFORE `download_tlc.py`:** Never hardcode external download URLs that might change or not be published yet. Build discovery first and test it standalone (`python -m src.ingestion.catalog_discovery --year-month 2025-01`).
- **Thought process:**
  - Scrapes the official NYC TLC data page using a polite `User-Agent` header.
  - Uses regex to extract all `.parquet` links matching `(yellow|green|fhv|fhvhv)_tripdata_(\d{4}-\d{2})\.parquet$`.
  - **Normalization choice:** Maps TLC's filename prefix `fhvhv` to our cleaner internal name `hvfhv` inside the dictionary key (while keeping TLC's original filename in MinIO).
  - Extracts the official `taxi_zone_lookup.csv` URL with a safe fallback (`DEFAULT_ZONE_LOOKUP_URL`).

#### 10. `src/ingestion/download_tlc.py`
- **Why AFTER `catalog_discovery.py`:** Imports `HTTP_HEADERS` and `get_official_tlc_urls()` directly from it.
- **Key engineering patterns to remember when hand-coding:**
  - **Auto-create bucket:** `ensure_bucket_exists()` calls `head_bucket` and creates `nyc-tlc` automatically on first run.
  - **Idempotency:** `file_exists_in_minio()` calls `head_object` and checks `ContentLength > 0` so re-running never duplicates or wastes bandwidth (`[SKIP]`).
  - **Low-RAM streaming:** Streams with `requests.get(..., stream=True)` in **8 MB chunks** to a `tempfile.NamedTemporaryFile(delete=False)`, uploads to MinIO, and **always deletes the temp file in `finally:`** so container disk never fills up.
  - **Empty-file guard:** Rejects `0`-byte downloads before uploading.
  - **Polite retries & rate-limit handling:** Retries up to `3` times with linear backoff (`5s`, `10s`) on HTTP `403`, `429`, `500`, `502`, `503`, `504`, plus `time.sleep(1)` between files.
  - **Hive-partitioned Bronze layout:**
    - `bronze/reference/taxi_zone_lookup.csv`
    - `bronze/trips/vehicle_type={vehicle}/year_month={year_month}/{original_filename}`
  - **Fast dev testing flag:** `--vehicles green` lets you smoke-test with a ~1.1 MB file instead of waiting on a ~480 MB HVFHV file. `--force` lets you explicitly overwrite when needed.

#### 11. `dags/nyc_tlc_monthly_etl.py`
- **Why LAST in Bronze:** Airflow is just the *scheduler/wrapper*. Always prove your Python CLI script works by hand before wrapping it in a `BashOperator`.
- **Key design decisions:**
  - `schedule="@monthly"`, `catchup=False` (won't accidentally backfill years of 500 MB files on enable!).
  - `max_active_runs=1` (protects laptop RAM by processing one month at a time).
  - `target_month = "{{ dag_run.conf.get('year_month', ds[:7]) }}"` lets you pass `{"year_month": "2025-01"}` when triggering manually in the UI, or automatically use the scheduled month otherwise.
  - `retries: 2`, `retry_delay: timedelta(minutes=3)`.

### Verification Snapshot (Completed)
- All 5 containers verified: `nyc_postgres` (healthy), `nyc_minio` (healthy), `nyc_airflow_init` (`Exited (0)`), `nyc_airflow_webserver` (healthy), `nyc_airflow_scheduler` (up).
- Both Postgres DBs exist (`airflow`, `nyc_mobility`).
- `logs/` files owned by `ash` (UID `1000`), not `root`.
- `catalog_discovery.py` discovered **607** published monthly Parquet links.
- Idempotency verified with `green 2025-01` (run 1: `uploaded=1`, run 2: `skipped=1`).
- **All 13 Bronze objects confirmed in MinIO (~1.67 GB):**
  - `taxi_zone_lookup.csv`
  - `2024-12`, `2025-01`, `2026-01` × (`fhv`, `green`, `hvfhv`, `yellow`)
- Airflow UI: `http://localhost:8080` (`admin` / `admin`) — DAG `nyc_tlc_monthly_etl` registered & paused.
- MinIO Console: `http://localhost:9001` (`minioadmin` / `minioadmin`).

---

## Phase 1 — Data Discovery & Profiling (PySpark Setup)

**Goal:** Smoke-test PySpark + Delta Lake + MinIO (`s3a://`) inside `nyc_airflow_scheduler` (zero Docker rebuilds!) and profile all 12 pilot Parquet files in one fast read-only scan per file so Silver cleaning rules are based on **real facts, not guesses**.

### Files Created / Updated (in exact hand-coding order)

#### 12. `src/spark_jobs/__init__.py` & `src/spark_jobs/spark_session.py` *(Permanent)*
- **Why BEFORE profilers (and every future Spark job):** Centralizes Spark configuration in one factory function (`get_spark_session(app_name)`).
- **Thought process:**
  - `master("local[2]")` uses 2 cores so the laptop stays responsive.
  - Explicitly pins `SPARK_PACKAGES` for PySpark `3.5.3` (Hadoop `3.3.4`): `io.delta:delta-spark_2.12:3.2.1`, `org.apache.hadoop:hadoop-aws:3.3.4`, and `com.amazonaws:aws-java-sdk-bundle:1.12.262`.
  - Sets `spark.jars.ivy` to `/tmp/.ivy2` so non-default Docker UID `1000` never hits permission errors when caching JARs.
  - Configures Hadoop S3A for MinIO (`path.style.access=true`, `connection.ssl.enabled=false`, `S3AFileSystem` pointing to `MINIO_ENDPOINT`).
  - Sets `spark.sql.session.timeZone=UTC` (preserves NYC wall-clock `timestamp_ntz` values untouched), `spark.driver.memory=2g` (laptop-friendly), `spark.sql.shuffle.partitions=8` (avoids Spark's default `200` overhead), and `setLogLevel("ERROR")` for clean report output.

#### 13. `src/discovery/__init__.py`, `profile_pilot_files.py`, & `profile_bronze.py` *(One-time Exploratory / Reference)*
- **Mental model:** Think of these as the `eda.ipynb` notebook before writing production code. They are **not** part of the monthly Airflow DAG — once Silver schemas/rules are locked in, production relies on automated DQ checks instead.
- **Why after `spark_session.py`:** Imports `get_spark_session()`.
- **Upgrades in `profile_bronze.py`:**
  - Dynamically lists every Parquet file in MinIO via `boto3` paginator (instead of hardcoding months).
  - Adds **schema hash fingerprinting** (`md5` of sorted column name + physical type pairs) to instantly spot schema drift across months.
  - Checks all **6 inconsistency categories** in a single `.agg(*aggs)` pass per file: schema/type drift, timestamps & calendar days (`observed_in_month_days`), duration anomalies (`<=0s`, `<60s`, `>4h`), locations (`null`, `264`, `265`, out of range), distance/fare/payment quirks (`void=6`, `flex_fare=0`, negative base/total/CBD fees), and HVFHV wait times / driver pay.
  - Outputs a structured Markdown report straight to `docs/bronze_profile_report.md` (redirected stdout; note Spark's Ivy header prints 1 line to stdout on startup, which we trimmed).

### Verification Snapshot & Key Real-Data Findings (`docs/bronze_profile_report.md` — `2m 1s`)
- PySpark (`3.5.3`) + Delta Lake (`3.2.1`) + Hadoop AWS S3A (`3.3.4`) JARs cached in `/tmp/.ivy2` (6 artifacts, ~282 MB).
- Scanned **79,178,998 rows** across all 12 pilot Parquet files + `taxi_zone_lookup.csv` (**265 zones, 69 in Manhattan**).
- Outputs saved to `logs/pilot_profile_report.json` (`17K`) and `docs/bronze_profile_report.md`.

| Vehicle | 2024-12 Rows | 2025-01 Rows | 2026-01 Rows | Cols (24-12 → 25-01 → 26-01) | Schema Hashes |
| :--- | ---: | ---: | ---: | :--- | :--- |
| `fhv` | 1,913,200 | 1,898,108 | 1,941,722 | `7 → 7 → 7` | `799bd30a8c` (unchanged) |
| `green` | 53,994 | 48,326 | 40,272 | `20 → 21 → 21` | `942c9e525b → 968426fbb1` |
| `hvfhv` | 21,068,851 | 20,405,666 | 20,940,373 | `24 → 25 → 25` | `b7e5281b62 → d2b8fdb84c` |
| `yellow` | 3,668,371 | 3,475,226 | 3,724,889 | `19 → 20 → 20` | `10a02f9f02 → b4d3c3f828` |

#### Critical Facts Discovered (Directly Drives Our Silver Layer Design)
1. **Schema drift (`cbd_congestion_fee`):** Added in `2025-01` for `yellow`, `green`, and `hvfhv` (absent in `2024-12`). No `request_source` column appeared in any of the 12 pilot files.
2. **Physical type & casing differences (lock Silver contracts explicitly):**
   - All timestamps are `timestamp_ntz`.
   - `fhv`: `dropOff_datetime` (camelCase), `PUlocationID`/`DOlocationID` are **`bigint`** (vs **`int`** in `yellow`/`green`/`hvfhv`).
   - `yellow` uses `Airport_fee` (capital `A`) vs `hvfhv` `airport_fee` (lowercase `a`).
3. **Zero `DAY_GAP`s, zero null timestamps, zero `void(6)` payments** across all 12 files (`31` observed in-month days for every file).
4. **Yellow `dur <= 0s` spiked sharply in `2026-01`:** `1,223` (`0.03%`) → `2,051` (`0.06%`) → **`45,070` (`1.21%`)**!
5. **Yellow Flex Fare (`payment_type = 0`) & null `passenger_count` match 1-to-1:** `8.89%` (`326,291`) → `15.54%` (`540,149`) → **`29.21%` (`1,088,058`)**. *Never drop null `passenger_count`!*
6. **Yellow negative fares & CBD fees:** `neg_base_fare` peaked in `2025-01` (`144,118`), `neg_total_amount` is `39,984–70,496`/mo, and `neg_cbd_fee` is `6,553` (`2025-01`) / `25,197` (`2026-01`).
7. **Green null `payment_type` & `passenger_count` jumped to `13.44%` in `2026-01`** (`1,981` → `1,836` → **`5,414`**), and `green 2025-01` had `1,836` null `cbd_congestion_fee` (`0` in `2026-01`). Green `ehail_fee` is `double` with `0` non-null rows.
8. **FHV location nulls are structural:** `null_pu` is `83.04%–86.93%` and `null_do` is `11.14%–17.47%`. *Keep them; do NOT drop.*
9. **HVFHV quirks:** `neg_wait_time` is `199,788–267,757`/mo (~1%), `wait > 2h` jumped from `32`/`23` to **`390`** in `2026-01`, `neg_base_fare` jumped from `2,010`/`2,427` to **`29,965`** in `2026-01`, while `neg_driver_pay` dropped (`995 → 313 → 56`). `on_scene_datetime` null rate dropped to `0.0%` in `2026-01`. Licenses: only `HV0003` and `HV0005`.
10. **Distance `<= 0 mi`:** Yellow `2.06%–3.38%`, Green `3.20%–5.56%`, HVFHV `0.01%–0.02%`.

### Yellow Taxi Column-by-Column Deep Dive (`src/discovery/profile_yellow_columns.py` → `docs/yellow_column_profile.md`)
- **Runtime:** `1m 46s` across `2024-12`, `2025-01`, `2026-01` (trimmed 1 stray Ivy stdout line).
- **SMOKING GUN — `VendorID = 7` explains the `45,070` zero-duration spike in `2026-01`!**
  - `VendorID = 7` has `44,705` rows in `2026-01` (`1.20%`) and **100%** (`39,108 + 4,971 + 424 + 202 = 44,705`) have `duration == 0s` — yet they are **real trips** (`avg_dist` `2.12–4.83 mi`, `avg_total` `$21–$41`)! Same pattern in `2025-01` (`1,051 + 128 + 27 = 1,206` = 100% of `VendorID = 7`).
  - *Silver design takeaway:* Never blindly drop `VendorID = 7` just because `duration == 0s` — flag `has_valid_duration = false` instead of dropping real revenue/trip counts!
- **Other Yellow column rules revealed:**
  - **Timestamps:** Extreme outliers (`2008-12-31` in `2024-12`, `-3,088,339s` min duration in `2025-01`).
  - **Distance:** `p99.9` is `28.97–30.24 mi`, but `max` is `269k–329k mi` (obvious meter glitches).
  - **Fares/Reversals:** `2025-01` `fare_amount` max hits `$863,372.12` (`p99.9 = $129`); `2026-01` shows exact symmetric reversal min/max (`±$2,555.20` fare, `±$2,560.20` total).
  - **Flex Fare (`payment_type = 0`):** **100%** null in `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, AND `Airport_fee` — plus `74%` (`2024-12`) → `90%` (`2025-01`) → `92%` (`2026-01`) have `tip_amount == 0`.
  - **`RatecodeID = 99`:** Appears in `1.15%` → `1.21%` → `2.98%` of rows (unknown/null equivalent code).
  - **`passenger_count`:** Includes `0` (`0.40%–0.83%`) and rare `7–9` values.

### Green Taxi Column-by-Column Deep Dive (`src/discovery/profile_green_columns.py` → `docs/green_column_profile.md`)
- **Runtime:** `52s` across `2024-12`, `2025-01`, `2026-01` (trimmed 1 stray Ivy stdout line).
- **Key Green findings to drive Silver rules:**
  - **No `payment_type = 0`:** Unlike Yellow, Green encodes unknown/Flex dispatches as **`payment_type IS NULL`**. Every `payment_type IS NULL` row (`1,981` / `1,836` / `5,414`) also has NULL `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `trip_type`, and `congestion_surcharge` (and NULL `cbd_congestion_fee` in `2025-01`, `0` nulls in `2026-01`).
  - **`VendorID = 6` appeared in `2026-01`** with `3,783` rows (`9.39%`), coinciding with the jump in `payment_type IS NULL` (`3.80%` → `13.44%`) and `avg_fare` dropping from `~$24–$28` to **`$9.84`** while `avg_total` stayed `$31.72`.
  - **`ehail_fee` is 100% NULL** across all 3 months (`53,994` / `48,326` / `40,272` nulls).
  - **No negative durations & no `VendorID = 7`:** Only `29–60` zero-second rows across Vendors `1` & `2`, but `p99.9` duration is `~84,247–85,090s` (~23.5h, max `86,388s` — 24h auto-cutoff).
  - **Distance glitches:** `trip_distance` `p99.9` is `26.65–28.40 mi`, while `max` hits `64,935–179,830.92 mi`.
  - **Tiny negative reversals:** `neg_total_amount` is `169` / `153` / `120`; `cbd_congestion_fee` has `0` negative rows.

### Standard FHV Column-by-Column Deep Dive (`src/discovery/profile_fhv_columns.py` → `docs/fhv_column_profile.md`)
- **Runtime:** `1m 3s` across `2024-12`, `2025-01`, `2026-01` (trimmed 1 stray Ivy stdout line).
- **Key FHV findings to drive Silver rules:**
  - **`pickup_datetime` is spotless** (`0` nulls, `0` outside-month rows across all 3 months), while **`dropOff_datetime` has wild typo years** (`1900-01-01` to `2029-01-23` in `2025-01`; `±1` to `+4` years off in `2024-12`/`2026-01`). `dur <= 0s` is near zero (`0` / `51` / `1`), and `dur > 4h` is `0.17%–0.25%`.
  - **`SR_Flag` is 100.00% NULL** across all 3 months.
  - **4-way NYC zone (`1..263`) matrix:** Both PU & DO valid is only `12.16%–16.11%`; **Only DO valid is `65.69%–72.32%`**; Only PU valid is `0.22%–0.79%`; Neither is `12.51%–18.77%`. Physical location IDs are `bigint` (cast to `int` in Silver).
  - **Base license cleanup needed:** `dispatching_base_num` has `0` nulls/`0` blanks (`1`/`83`/`0` casing/ws issues). `Affiliated_base_number` has **blank strings** (`11,631` / `17,815` / `94`), **new NULLs in `2026-01`** (`141,985`, `7.31%`), and **`7,190–16,542` lowercase/whitespace rows** — normalize with `NULLIF(UPPER(TRIM(...)), '')`.

### HVFHV Column-by-Column Deep Dive (`src/discovery/profile_hvfhv_columns.py` → `docs/hvfhv_column_profile.md`)
- **Runtime:** `10m 57s` across **62,414,890 rows** (`2024-12`, `2025-01`, `2026-01`, 2 Spark passes/file; trimmed 1 stray Ivy stdout line).
- **Key HVFHV findings to drive Silver rules:**
  - **`on_scene_datetime` & `originating_base_num` nulls are Lyft (`HV0005`):** Lyft had `99.69–99.72%` null `on_scene_datetime` in `2024-12`/`2025-01`, then **`0.00%`** in `2026-01`. `originating_base_num` remains `99.69–99.72%` null for Lyft across all 3 months (Uber is `~0.00%`).
  - **Negative wait times (`pickup - request`):** `0.98%–1.28%` (~200k–268k rows/mo, both Uber & Lyft) — median is **`-287s` to `-356s` (~5–6 min)**, `p05` is `-1,062s` to `-1,213s`! *Flag / null invalid wait times instead of dropping trips or clamping to `0`.*
  - **2026-01 Uber fare/pay anomaly:** Uber `neg_fare` jumped `12.5×` (`1,972` / `2,393` → **`29,934`**), Uber `zero_fare` jumped `36×` (`444` / `832` → **`29,715`**), `driver_pay == 0` jumped to **`52,153`** (vs `5,099` / `4,225`), and `trip_time == 0` jumped to **`737`** (vs `6` / `4`).
  - **All 5 Y/N flags are spotless** (`0` nulls, `0` blanks, `0` unexpected values across 62.4M rows). Lyft began reporting `shared_request_flag = 'Y'` in `2026-01` (`1,469`).
  - **Clean timestamps, locations & surcharges:** `0` null timestamps, `0` outside-month pickups, `95.59%–96.00%` complete NYC OD pairs (`1..263`), `|trip_time - dur_sec| > 5s` ≤ `0.01%`, and **zero negative values** across `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `airport_fee`, `cbd_congestion_fee`, and `tips` (only `base_passenger_fare` and `driver_pay` ever go negative).

### Full 2024–2025 Bronze Backfill via Isolated Temporary Airflow DAG
- **Why isolated (`tmp_backfill_2024_2025`)?** To run all 22 missing months (`2024-01`–`2024-11`, `2025-02`–`2025-12`) natively through Airflow (`max_active_runs=1`, laptop-RAM safe) **without polluting** `nyc_tlc_monthly_etl` with backfill run history or task logs.
- **Airflow 2.10.4 gotcha:** `airflow dags trigger` uses `--exec-date` (not Airflow 3's `--logical-date`).
- **Result:** **22/22 `success`** (`05:46:34Z`–`06:31:59Z`, ~45 min total). MinIO now holds **100 Bronze trip Parquet files (`13.37 GB`)**: **96/96** for `2024-01`–`2025-12` + 4 pilot files for `2026-01` (plus `taxi_zone_lookup.csv`). Disk: `55G` used / `38G` free (`60%`).
- **Zero-residue cleanup pattern:**
  1. Delete `dags/tmp_backfill_2024_2025.py` *first* so Airflow doesn't re-parse it.
  2. Delete `logs/dag_id=tmp_backfill_2024_2025/`.
  3. Run `airflow dags delete -y tmp_backfill_2024_2025` (removed all `48` metadata DB rows).
  4. Verify `nyc_tlc_monthly_etl` still has `0` runs (`No data found`).

## Milestone 2 (Step 1) — Lean Page 1 Silver Delta Layer

**Goal:** Transform raw Bronze Parquet files into 4 standardized, ACID Delta Lake tables (`yellow_trips`, `green_trips`, `fhv_trips`, `hvfhv_trips`), plus `quarantine_trips` and `file_control`, with **only** the 3 hard Page 1 quarantine rules (`NULL_PICKUP`, `OUTSIDE_MONTH`, `VOIDED_TRIP`) so no real trips (like Yellow Flex Fare, `VendorID = 7`, or null-location FHV) are lost.

### Files Created (in exact hand-coding order)

#### 14. `src/spark_jobs/silver/__init__.py` & `src/spark_jobs/silver/common_rules.py`
- **Why BEFORE `build_silver.py`:** Separates reusable Delta/audit mechanics from per-vehicle column mappings.
- **Core responsibilities (4 clean functions):**
  1. `standardize_columns()` — Case-insensitive raw→`snake_case` mapping, fixed Spark types (`smallint` IDs/flags, `double` money/distance, `timestamp`), explicit `NULL` for optional `cbd_congestion_fee` in 2024 files, and derived `pickup_date`.
  2. `apply_hard_quarantine_rules()` — Mutually exclusive `rejection_reason`: `NULL_PICKUP` → `OUTSIDE_MONTH` → `VOIDED_TRIP` (`payment_type == 6` for Yellow/Green only; keeps `NULL` and `0`!).
  3. `compute_audit_counts()` — Single-pass accounting check verifying `source_rows == bad_pickup + outside_month + void + eligible` (`UNBALANCED` guard) and `observed_days == expected_days` (`DAY_GAP` guard, leap-year aware via `calendar.monthrange`).
  4. `write_silver_partition()`, `write_quarantine_partition()`, `write_file_control_row()` — Idempotent Delta `replaceWhere` writes per `year_month` (skipping quarantine full scan when `quarantine_count == 0`).
- **Real bug hit & fixed:** `FILE_CONTROL_SCHEMA` defined `processed_at` as non-nullable (`False`), so passing `None` into `spark.createDataFrame` threw `PySparkValueError: [CANNOT_BE_NONE]` before `.withColumn(..., F.current_timestamp())` ran. Fixed by passing `datetime.now(timezone.utc)` directly in Python.

#### 15. `src/spark_jobs/silver/build_silver.py`
- **Why AFTER `common_rules.py`:** Holds `VEHICLE_CONFIGS` (exact column contracts for all 4 services; drops dead/redundant `ehail_fee`, `SR_Flag`, and `trip_time`), skips already-`READY` `(year_month, service_code)` pairs on reruns (`--force` to rebuild), and provides `--month` / `--year` / `--service` CLI flags.

### Smoke Test Verified (`--month 2024-01`, `3m 29s`)
- All 4 services wrote cleanly to `s3a://nyc-tlc/silver/` and registered **`READY`** in `silver/file_control`:
  - `FHV`: `1,290,116` source = `1,290,116` eligible + `0` quarantined (`31/31` days)
  - `GREEN`: `56,551` source = `56,549` eligible + `2` `OUTSIDE_MONTH` (`185` negative totals kept & counted, `31/31` days)
  - `HVFHV`: `19,663,930` source = `19,663,930` eligible + `0` quarantined (`31/31` days)
  - `YELLOW`: `2,964,624` source = `2,964,606` eligible + `18` `OUTSIDE_MONTH` (`35,503` negative totals kept & counted, `31/31` days)

### Full 2024 + 2025 Silver Build Verified (`96/96 READY`, `0` Errors)
- **`--year 2024`:** `27m 3s` (auto-skipped `2024-01`) → **`48/48 READY`** (`0` non-`READY`).
- **`--year 2025`:** `31m 8s` → **`48/48 READY`** (`0` non-`READY`).
- **Disk usage after both Bronze + Silver 2024–2025:** `73G` used / **`19G` free (`80%`)**.
- **Combined 2024–2025 eligible trips:** **`616,880,871`** (`298,930,128` in 2024 → `317,950,743` in 2025), total quarantined: **`1,046`** (all `OUTSIDE_MONTH`, `0` `NULL_PICKUP`, `0` `VOIDED_TRIP`).

| Year | Service | Months | Source Rows | Eligible Rows | Quarantined (`out_mo`) | Neg Total Rows (Kept) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| `2024` | `FHV` | 12 | 17,630,326 | 17,630,326 | 0 | `NULL` |
| `2024` | `GREEN` | 12 | 660,218 | 660,054 | 164 | 2,172 |
| `2024` | `HVFHV` | 12 | 239,470,448 | 239,470,448 | 0 | `NULL` |
| `2024` | `YELLOW` | 12 | 41,169,720 | 41,169,300 | 420 | 609,340 |
| `2025` | `FHV` | 12 | 25,047,544 | 25,047,544 | 0 | `NULL` |
| `2025` | `GREEN` | 12 | 591,375 | 591,127 | 248 | 1,772 |
| `2025` | `HVFHV` | 12 | 243,589,684 | 243,589,684 | 0 | `NULL` |
| `2025` | `YELLOW` | 12 | 48,722,602 | 48,722,388 | 214 | 973,719 |

*(Spot the real-world story already jumping out: Standard FHV surged **+42.1%** YoY `17.6M → 25.0M`, Yellow surged **+18.3%** YoY `41.2M → 48.7M`, HVFHV grew **+1.7%** YoY `239.5M → 243.6M`, and Green slipped **-10.4%** YoY `660K → 591K`!)*

### Status
- Milestone 2 Step 1 (Silver Delta layer for full `2024 + 2025`) **COMPLETE (`96/96 READY`)**.

---

## Milestone 2 (Step 2) — Page 1 PostgreSQL Gold Data Mart

**Goal:** Aggregate 616.88M Silver trips into a tiny, constraint-hardened PostgreSQL star schema (`nyc_mobility` database, `gold` schema) with float-safe query functions and 6 automated reconciliation gates — so the live Streamlit dashboard loads instantaneously with zero Spark queries at UI time.

### Files Created (in exact hand-coding order)

#### 16. `sql/init_market_landscape.sql`
- **Why BEFORE `build_market_landscape.py`:** Defines the target schema, `CHECK` constraints, dimension seeds, and query functions before the Python loader inserts rows.
- **4 tables in `gold` schema:**
  - `gold.dim_service` (4 rows: `HVFHV`, `YELLOW`, `FHV`, `GREEN` — **never** stores synthetic `ALL`)
  - `gold.dim_date` (1,826 dense days, `2023-01-01`–`2027-12-31`, leap-year safe)
  - `gold.fact_market_daily` (`2,924` rows for 2024–2025: 1 additive measure `recorded_trips`, indexed on `(service_code, pickup_date)`)
  - `gold.market_coverage` (`96` audit rows enforcing `status = 'READY'` row-accounting & day-count `CHECK` constraints)
- **3 reusable SQL functions (single source of truth for math):**
  - `gold.market_period(p_start, p_end)` — returns 4 services + synthetic `ALL` row with exact float-safe `avg_daily_trips` & `share_pct`.
  - `gold.market_compare(curr_start, curr_end, base_start, base_end)` — computes `net_trips`, `trip_growth_pct`, `daily_growth_pct`, `share_change_pp`, and `contribution_pp`.
  - `gold.market_history(p_grain, p_start, p_end)` — dense time series emitting explicit `NULL` rows for missing gap buckets so trend lines break cleanly.

#### 17. `src/spark_jobs/gold/__init__.py` & `src/spark_jobs/gold/build_market_landscape.py`
- **Why AFTER `sql/init_market_landscape.sql`:** Reads `silver/file_control`, enforces the **all-4-services `READY` release gate** (holding partial months as `HELD`), runs a column-pruned scan on `pickup_date` only across all 4 Silver Delta tables, atomically replaces `market_coverage` + `fact_market_daily` in a **single PostgreSQL transaction**, and runs **6 automated reconciliation assertions**.

### Verified Build & 6 Reconciliation Gates (`1m 24s`, `0` Errors)
- Loaded atomically: **`96` coverage rows**, **`2,924` daily fact rows** (`24` released months: `2024-01`..`2025-12`).
- `[PASS]` Gate 1: Every `READY` `(month, service)` matches Silver `eligible_rows` 100%.
- `[PASS]` Gate 2: `source_rows == bad + outside + void + eligible` on all rows.
- `[PASS]` Gate 3: Every released month has exact `4 * expected_days` rows.
- `[PASS]` Gate 4: 4-service shares sum to `100.000000%` (`drift = 1.42e-14`).
- `[PASS]` Gate 5: `2025 vs 2024` waterfall reconciles (`net_diff = 0`, `share_chg_err = 6.66e-16`, `contrib_err = 0.00e+00`).
- `[PASS]` Gate 6: Non-negative counts verified (`min daily trips = 704`).

### Real `2025 vs 2024` Snapshot (`gold.market_compare`)
| Service | 2025 Trips (365d) | 2024 Trips (366d) | Avg/Day (2025) | Net Trips | Trip Growth % | Daily Growth % | Share % | Share Chg (pp) | Contrib (pp) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `HVFHV` | 243,589,684 | 239,470,448 | 667,369.00 | +4,119,236 | +1.7201% | +1.9988% | 76.6124% | -3.4968 | +1.3780 |
| `YELLOW` | 48,722,388 | 41,169,300 | 133,485.99 | +7,553,088 | +18.3464% | +18.6706% | 15.3239% | +1.5517 | +2.5267 |
| `FHV` | 25,047,544 | 17,630,326 | 68,623.41 | +7,417,218 | +42.0708% | +42.4600% | 7.8778% | +1.9800 | +2.4813 |
| `GREEN` | 591,127 | 660,054 | 1,619.53 | -68,927 | -10.4426% | -10.1973% | 0.1859% | -0.0349 | -0.0231 |
| **`ALL`** | **317,950,743** | **298,930,128** | **871,097.93** | **+19,020,615** | **+6.3629%** | **+6.6543%** | **100.0000%** | **0.0000** | **+6.3629** |

### Status
- Milestone 2 Step 2 (Page 1 PostgreSQL Gold Data Mart) **COMPLETE (`6/6` gates `PASS`)**.

---

## Milestone 2 (Step 3) — Live Streamlit Page 1 Dashboard

**Goal:** Connect the approved Page 1 executive dashboard directly to `nyc_mobility.gold.*` with zero duplicated business math in Python (PostgreSQL functions remain the single source of truth), while leaving `sandbox/` untouched.

### Files Created (in exact hand-coding order)

#### 18. `src/dashboard/__init__.py` & `src/dashboard/db.py`
- **Why BEFORE `page1_market_landscape.py`:** Centralizes PostgreSQL connection pooling/credentials (loaded from `.env` via `python-dotenv`, host `localhost:5432`, DB `nyc_mobility`) and wraps all SQL queries with `@st.cache_data(ttl=60)` so new monthly pipeline loads appear automatically within 60 seconds.
- **Host dependency added:** Installed `psycopg2-binary` (`2.9.13`) on host Python `3.14.6`.

#### 19. `src/dashboard/page1_market_landscape.py`
- **Why AFTER `db.py`:** Pure UI/visualization layer — calls `gold.market_period()`, `gold.market_compare()`, `gold.market_history()`, and `gold.market_coverage()`.
- **Key design choices to remember when hand-coding:**
  - **Dynamic period discovery:** Available complete months, complete 3-month quarters, full years, and partial YTD years are derived straight from `gold.market_coverage` (`status = 'READY'`), never hardcoded.
  - **Highlight-only Service Focus across ALL 4 visuals:** Uses a custom per-bar `go.Bar` waterfall (since `go.Waterfall` lacks per-bar colors) and pandas `Styler` row highlighting so dimming non-selected services never removes them from the 100% share denominator.
  - **Audit transparency:** Bottom expander holds both live Math Checks and the raw `gold.market_coverage` table.
  - **Modern Streamlit APIs (`1.58.0`):** `st.segmented_control` and `width="stretch"` (zero deprecated `use_container_width`).
  - **Side-by-side ports:** Sandbox mock stays untouched on `:8501`; live Gold-backed dashboard runs on `:8502`.

### Verified Live Numbers (`AppTest` — All Views & Toggles `PASS`)
- `All Time`: `616.88M` trips (`731 days • 24 mo`), `843.9K/day`, `Net Trip Change (2024 → 2025): +19.02M` (`+6.36%`).
- `Yearly 2025 vs 2024`: `+6.36%` (`2024` cleanly shows `N/A`).
- `Quarterly 2025-Q4`: `+8.57%` YoY (`2024-Q4`), `+9.28%` QoQ (`2025-Q3`).
- `Monthly 2025-12`: `+6.31%` YoY (`2024-12`), `+3.89%` MoM (`2025-11`).
- All 4 reconciliation checks `PASS` across every `Service Focus` option.

### Status
- **Page 1 (`Market Landscape`) is LIVE end-to-end: Bronze → Silver (Delta) → Gold (PostgreSQL) → Streamlit (`http://localhost:8502`).**

---

## Milestone 2 (Step 4) — Page 2 (`Geographical Landscape`) PostgreSQL Gold Mart

**Goal:** Build the lean monthly geographical Gold mart directly from existing `2024–2025` Silver Delta tables (zero Silver rewrite), reusing `gold.dim_date` and `gold.dim_service` from Page 1.

### Files Created (in exact hand-coding order)

#### 20. `sql/init_geo_landscape.sql`
- **3 new tables** in `nyc_mobility.gold`:
  - `gold.dim_location` (`267` rows: 265 official TLC zones + `-1 MISSING` + `-2 UNMAPPED`, with `geo_status`, `airport_code`, and `is_nyc` strictly `TRUE` for the 5 NYC boroughs)
  - `gold.fact_geo_monthly` (`3,199,663` rows, **`333 MB`**; total DB **`341 MB`**) at monthly grain `(month_start, service_code, pickup_key, dropoff_key)`
  - `gold.geo_coverage` (`96` audit rows enforcing 4-way partition `both + pickup_only + dropoff_only + neither == eligible_rows`)
- **5 float-safe SQL functions:** `gold.geo_summary`, `gold.geo_endpoint_activity`, `gold.geo_service_flow` (for the Sankey), `gold.geo_borough_od`, and `gold.geo_balance` (strictly complete pairs `B` so citywide net flow sums to exact `0`).

#### 21. `src/spark_jobs/gold/build_geo_landscape.py`
- Downloads/fingerprints `taxi_zone_lookup.csv` (`lookup=tlc_1a99e1050922`), upserts `gold.dim_location`, reads ONLY `pu_location_id` and `do_location_id` from Silver one month at a time, bulk-loads atomically via PostgreSQL `COPY`, and runs **6 automated reconciliation gates**.

### Verified Build & 6 Reconciliation Gates (`2024-01` smoke test + `2024-02`–`2025-12` in `16m 39s`, `0` Errors)
- **`96/96 READY`** (`24` months × `4` services), **`3,199,663`** route rows, **`333 MB`** fact table (**`341 MB`** total `nyc_mobility` DB).
- `[PASS]` Gate 1: Every published `(month, service)` matches Page 1 `fact_market_daily` 100%.
- `[PASS]` Gate 2: `eligible_rows == both + pickup_only + dropoff_only + neither` on all `READY` rows.
- `[PASS]` Gate 3: Mapped pickups (`P`), drop-offs (`D`), and pairs (`B`) match `geo_coverage` 100%.
- `[PASS]` Gate 4: Net flow sums to `0`, OD matrix == `B` (`556,313,025`), Inter + Intra == `B`.
- `[PASS]` Gate 5: Borough geographic shares sum to `100.000000%` (`drift = 1.42e-14`).
- `[PASS]` Gate 6: `2024-01` EXACT ground-truth match (`23,975,201 N | 22,944,114 P | 22,872,829 D | 22,042,497 B | Brooklyn +122,914, Bronx +27,355, Staten Island +2,515, Queens -18,183, Manhattan -134,601`).

### Full `2024–2025` Snapshot (`gold.geo_summary` & `gold.geo_balance`)
- **Totals:** `616,880,871 N` | `581,926,075 P` (`94.33%`) | `583,427,631 D` (`94.58%`) | `556,313,025 B` (`90.18%`) | `132,735,703` inter-borough.
- **Standard FHV reality check:** `18.76%` pickup coverage vs. `81.25%` drop-off coverage (`17.98%` complete pair coverage) — explains why citywide `D > P` (`+1.50M`) and proves why Net Flow MUST use complete pairs `B`, never `D - P`.
- **2-Year Borough Net Flows (sum = `0`):** Brooklyn `+2,493,925`, Queens `+1,711,911`, Bronx `+701,915`, Staten Island `+12,681`, Manhattan `-4,920,432`.

### Status
- Milestone 2 Step 4 (Page 2 PostgreSQL Gold Data Mart) **COMPLETE (`96/96 READY`, `6/6` gates `PASS`)**. Ready to wire the live Streamlit Page 2 dashboard.

---

## Milestone 2 (Step 5) — Live Streamlit Page 2 Dashboard

**Goal:** Wire the approved Page 2 (`Geographical Landscape`) dashboard directly to `nyc_mobility.gold.*` with zero duplicated business math and zero dependency on `sandbox/`.

### Files Added / Updated (in exact hand-coding order)

#### 22. `src/dashboard/assets/`
- Copied static reference GeoJSONs (`nyc_taxi_zones.geojson`, `nyc_boroughs.geojson`, `surrounding_land.geojson`) so production dashboards stay self-contained even if `sandbox/` is deleted.

#### 23. `src/dashboard/db.py`
- Added `@st.cache_data(ttl=60)` wrappers for all 5 Gold Page 2 functions (`geo_summary`, `geo_endpoint_activity`, `geo_service_flow`, `geo_borough_od`, `geo_balance`), plus `fetch_dim_location`, `fetch_geo_coverage`, `fetch_corridor_top_zones`, and `fetch_airport_activity` (passing `tuple[str, ...]` converted to `list()` for `TEXT[]`).

#### 24. `src/dashboard/page2_geo_landscape.py`
- **Dynamic period discovery** strictly from `gold.geo_coverage` (`status = 'READY'` across all 4 services).
- **Row 1:** 4 Snapshot KPI Cards (`P`, `D`, Inter-Borough Share, `B / N` + FHV PU/Pair note).
- **Row 2:** Contextual map controls + layered SVG choropleth (surrounding grey NY/NJ/CT counties, muted blue water `#DCE8F4`, zoomed-borough soft grey context, decimated official 5-borough outlines, pre-formatted hover tooltips, unclipped colorbar, Mercator aspect-ratio framing) + Ranked Horizontal Bars.
- **Row 3:** Plotly `go.Sankey` Service → Geography flow (`All NYC` = 5 boroughs, single borough = Top 8 zones + `Other <Borough> Zones`, highlight-only `Service Focus` with FHV-excluded reset guard, Pickups fallback note on `Net Flow`) + `5×5` Borough OD Matrix + Top 10 Zone-to-Zone Corridor Drill-Down.
- **Row 4:** Airport Activity Strip (`JFK 132`, `LGA 138`, `EWR 1`) + live Math Reconciliation (`7/7` checks) & `gold.geo_coverage` audit table.

### Verified Live Numbers (`AppTest` — All 9 States & `7/7` Checks `PASS`)
- `2025` default reconciliation: `317,950,743` eligible (`4-way partition exact`), net flow sum = `0`, `OD == Inter+Intra == 283,928,794`, borough & all-zone share drift = `0.00e+00`, `0` unmapped (`-2`) IDs.
- `2024-01` monthly check: exact `22,944,114` mapped pickups in Sankey.
- Tested `All Time`, `Yearly`, `Quarterly`, `Monthly`, `Excl. Standard FHV`, `Queens` zoom (`Other Queens Zones (2.51M)`), `Drop-offs`, `Net Flow`, and `Growth %` (`0` exceptions).

### Status
- **Page 2 (`Geographical Landscape`) is LIVE end-to-end: Bronze → Silver (Delta) → Gold (PostgreSQL) → Streamlit (`http://localhost:8504`).**

---

## Milestone 2 (Step 6) — Page 3 (`Temporal Landscape`) PostgreSQL Gold Mart

**Goal:** Build the lean single-fact hourly temporal Gold mart (`gold.fact_temporal_hourly` + citywide materialized view `gold.mv_temporal_hourly_city`) directly from existing `2024–2025` Silver Delta tables (zero Silver rewrite, zero duplicate citywide ETL).

### Files Created (in exact hand-coding order)

#### 25. `sql/init_temporal_landscape.sql`
- **`gold.v_temporal_calendar` (view):** Auto-detects US `America/New_York` DST transition dates (`2024-03-10`, `2024-11-03`, `2025-03-09`, `2025-11-02`).
- **`gold.fact_temporal_hourly`:** **`9,677,933` rows (`1,060 MB`)** at `(pickup_date, pickup_hour, service_code, pickup_key)` grain, indexed on `(pickup_key, pickup_date)`.
- **`gold.mv_temporal_hourly_city` (materialized view):** **`70,163` rows (`5,776 kB`)** for sub-second citywide reads.
- **`gold.temporal_coverage`:** **`96/96 READY`** monthly clock-slot & DST audit rows.
- **Total `nyc_mobility` DB size:** **`1,408 MB`** across all 3 pages.
- **3 serving functions:** `gold.temporal_hourly_series` (auto-routes `all` to MV), `gold.temporal_daily_series` (zero-fills quiet zones within released months), `gold.temporal_pickup_coverage` (citywide FHV safeguard before geo filtering).

#### 26. `src/spark_jobs/gold/build_temporal_landscape.py`
- Reads only `pickup_date`, `pickup_datetime`, `pu_location_id` from Silver per month, commits atomically via PostgreSQL `COPY`, refreshes `mv_temporal_hourly_city`, and runs **6 automated reconciliation gates**.

### Verified Build & 6 Reconciliation Gates (`2024-01` in `2m 37s` + `2024-02`–`2025-12`, `0` Errors)
- `[PASS]` Gate 1: `fact_temporal_hourly` and `mv_temporal_hourly_city` match Page 1 `fact_market_daily` 100% by `(date, service)`.
- `[PASS]` Gate 2: Page 3 `(month, service, pickup_key)` matches Page 2 `fact_geo_monthly` 100%.
- `[PASS]` Gate 3: Clock-slot & DST audit logged cleanly — **real-world Spring Forward `02:xx` ghost rows caught:** `2024-03` (`FHV=16`, `HVFHV=79`), `2025-03` (`FHV=15`, `HVFHV=85`), `0` in Yellow/Green. Green also had 9 quiet overnight zero-trip hours across 2 years.
- `[PASS]` Gate 4: `168/168` weekly cells present; all 4 service hourly shares sum to `100%` (`drift=2.84e-14`).
- `[PASS]` Gate 5: Hour bounds `[0..23]` and positive counts (`min=1`).
- `[PASS]` Gate 6: `2024-01` exact ground-truth match (`Mon 01:00 = 9,218 med / 22,230.8 mean | Peak 18:00 = 48,791 | Sat = 895,569.5 | Ratio = 8.46x | Wknd = +10.65% | Jan 29 = -0.74%`).

### Status
- Milestone 2 Step 6 (Page 3 PostgreSQL Gold Mart) **COMPLETE (`96/96 READY`, `6/6` gates `PASS`)**. Ready to wire the live Streamlit Page 3 dashboard.

---

## Milestone 2 (Step 7) — Live Streamlit Page 3 Dashboard

**Goal:** Wire the approved decluttered Page 3 (`Temporal Landscape`) dashboard directly to `nyc_mobility.gold.*` with zero dependency on `sandbox/` and zero duplicated business math.

### Files Updated / Created (in exact hand-coding order)

#### 27. `src/dashboard/db.py`
- Added `@st.cache_data(ttl=60)` wrappers for `gold.temporal_coverage`, `gold.temporal_hourly_series` (auto-routes citywide to `mv_temporal_hourly_city`), `gold.temporal_daily_series`, and `gold.temporal_pickup_coverage`.

#### 28. `src/dashboard/page3_temporal_landscape.py`
- **Decluttered single control row + `⚙️ Options` popover:** Dynamic periods from `gold.temporal_coverage`, `Services` dropdown, `Geography` dropdown (all 263 real NYC zones from `gold.dim_location`), `Statistic` (`Median` | `Mean`), and 1-click **Load Jan 2024 Preset** (`on_click` callback).
- **Zero-fill safeguard:** Missing quiet zone/service hours on normal dates are zero-filled before computing `Median`/`Mean` so sparse overnight zeros never bias averages upward.
- **Row 1–4:** 4 KPI cards → 70/30 Hero `7×24` Heatmap (`y=4.5` divider line) + Slim Slot Inspector → Full-width unified 4-service hourly overlay (`Hourly Share %` / `Typical Pickups`) → 3 full-width tabs (`Daily Anomaly Calendar`, `Monthly Seasonality (YoY)`, `Math & DST Checks` + raw `gold.temporal_coverage` audit log).

### Verified Live Against PostgreSQL (`AppTest` — All 6 States & `4/4` Checks `PASS`, `0` Warnings)
- **`2025-12` default:** `168/168` slots, `max_drift=0.00e+00`, `max_abs_diff=0`.
- **`Jan 2024` exact live ground truth:** `Peak Hour 18:00–18:59 (48.8K/hr)`, `Peak Day Saturday (895.6K/day)`, `Ratio 8.46×`, `Wknd vs Wkdy +10.7%`, **`Monday 01:00`: `Median 9,218` vs. `Mean 22,231 (+141.2% vs med)`**.
- **`Yearly 2025` (`omitted=2`), `All Time` (`omitted=4`), live FHV warning (`18.8%` citywide), and indexed `JFK Airport (132)` zone path all `PASS`.**

### Status
- **ALL 3 Core Pages are LIVE end-to-end (Bronze → Silver Delta → Gold PostgreSQL → Streamlit):**
  - Page 1 (`Market Landscape`) — `src/dashboard/page1_market_landscape.py`
  - Page 2 (`Geographical Landscape`) — `src/dashboard/page2_geo_landscape.py` (`:8504`)
  - Page 3 (`Temporal Landscape`) — `src/dashboard/page3_temporal_landscape.py` (`:8505`)

---

## Milestone 2 (Step 8) — Page 4 (`Financial Landscape`) Gold Mart & Live Dashboard

**Goal:** Build the lean 3-table Page 4 financial Gold mart (`int64` exact cents + `$0.50` price/tip/pay bins) and wire the approved story-first 4-Act TLC Factbook dashboard directly to `nyc_mobility.gold.*`.

### Files Added / Updated (in exact hand-coding order)

#### 29. `src/spark_jobs/diagnostics/profile_financial_silver.py`
- Read-only `2024–2025` financial diagnostic (`6m 04s`, 574M rows): confirmed Yellow Flex Fare (`payment_type = 0`) grew **`9.94% → 23.83%`** (`NULL` NYS congestion/ratecode), Green `NULL` grew **`3.69% → 8.44%`**, exact Jan 5, 2025 CBD tariffs (`$0.75` Taxi / `$1.50` HVFHV), huge Taxi receipt component gap (`81–88%` Flex Fare, `20–22%` Card/Cash), and **`0` fractional-cent rows** across all 574M trips.

#### 30. `sql/init_financial_landscape.sql` & `src/spark_jobs/gold/build_financial_landscape.py`
- 3 lean tables: `gold.fact_financial_monthly` (`193` rows/mo), `gold.fact_financial_bins` (`~20.7K` `$0.50` bin rows/mo), and `gold.financial_coverage` (5-way audit keeping **`FHV` strictly `UNSUPPORTED`**).
- **`2024-01` & `2025-01` smoke test (`10m 24s`):** all **`4/4` reconciliation gates `PASS`** (`2024-01 = 23,975,201`, zero CBD in 2024, exact HVFHV bill identity). Remaining 22 months pending user go-ahead.

#### 31. `src/dashboard/db.py` & `src/dashboard/page4_financial_landscape.py`
- Added plain-`SELECT` `@st.cache_data(ttl=60)` wrappers (`fetch_financial_coverage`, `fetch_financial_monthly`, `fetch_financial_bins`).
- Story-first 4-Act layout with strictly **2 global filters** (`Period` dynamically discovered from `gold.financial_coverage` + `Pickup Borough`), always comparing **Taxi vs. HVFHV**:
  1. Macro Pulse (4 KPIs) → 2. Trip Cost Ladder + Where Every `$100` Goes → 3. Jan 5, 2025 Congestion Shift + Yellow Payment Shift & Honest Tipping → 4. Tabs (`HVFHV Driver Economics`, `Coverage & Audit`).
- **Verified live (`AppTest`, `0` warnings, `5/5 PASS`):** `2025-01` vs `2024-01`: Daily Farebox **`$22.08M/day` (`+6.8% YoY`)**, Effective Cost/Mi **`$7.35` Taxi vs. `$6.12` HVFHV**, Congestion Fees **`$38.34M`** (`NYS $27.23M` · `CBD $11.11M`), `2024-01` cleanly shows `CBD: N/A`.

### Status
- **Page 4 (`Financial Landscape`) is LIVE on `http://localhost:8507` (`2024-01` & `2025-01` loaded; full 24-month backfill ready when requested).**

---

## Milestone 3 (Step 1) — End-to-End Monthly Airflow Orchestration

**Goal:** Chain the entire medallion pipeline inside `dags/nyc_tlc_monthly_etl.py` with zero edits to Silver, Gold SQL, or Dashboards 1–4.

### File Updated

#### 32. `dags/nyc_tlc_monthly_etl.py`
- **Schedule:** `0 6 10 * *` (10th of each month, 06:00 UTC), `catchup=False`, `max_active_runs=1`, `is_paused_upon_creation=True`.
- **Target month rule:** Uses `dag_run.conf.get('year_month')` for manual triggers (e.g. `{"year_month": "2026-01"}`), otherwise defaults to **`data_interval_end.subtract(months=2).strftime('%Y-%m')`** to match TLC's ~2-month publishing lag.
- **8 sequential tasks (1 Spark JVM at a time for laptop RAM safety):**
  `ingest_tlc_to_minio_bronze` → `check_all_4_bronze_files` (`ShortCircuitOperator`) → `build_silver_delta` → `build_gold_market` *(runs first to publish `gold.market_coverage`)* → `build_gold_geo` → `build_gold_temporal` *(also refreshes `mv_temporal_hourly_city`)* → `build_gold_financial` → `analyze_gold_schema` (`ANALYZE gold.*`). All 4 Gold builders now receive `--month {target_month}` for consistent incremental monthly loads.
- **Verified inside `airflow-scheduler`:** `DagBag` parsed cleanly (`0` import errors), topological order confirmed, and `check_all_4_bronze_files` verified against real MinIO (`2026-01` → `True`, `2029-12` → `False`).

#### 33. `src/ingestion/download_tlc.py` & `src/spark_jobs/gold/build_market_landscape.py`
- **`download_tlc.py` (fast path + optional strict mode):**
  - Added `expected_bronze_key()` (`fhvhv` prefix mapping for `hvfhv`) and a pre-scrape existence check so when `force=False` and all requested Bronze Parquet files + `taxi_zone_lookup.csv` already exist in MinIO, it skips scraping `nyc.gov` entirely.
  - Returns the `summary` dict (`uploaded`, `skipped`, `not_published`) and adds optional `--fail-if-missing` to exit non-zero if any requested file is not yet published.
- **`build_market_landscape.py` (incremental `--month` parity):**
  - Added `ym_bounds()` and optional `--month YYYY-MM` CLI argument (full refresh when omitted) so all 4 Gold builders support identical incremental atomic upsert (`DELETE` + reload only target month(s) in `gold.market_coverage` & `gold.fact_market_daily`).
- **Verified inside `airflow-scheduler`:**
  - `download_tlc.py --year-month 2026-01` → `[SKIP] All 4 Bronze file(s) and zone lookup already exist for 2026-01 — skipping catalog scrape.`
  - `build_market_landscape.py --month 2024-01` → `Loaded PostgreSQL atomically (incremental 1 mo, 1 released mo): 4 coverage rows, 124 daily fact rows.` All **`6/6` reconciliation gates `PASS`** (`drift=1.42e-14`, `net_diff=0`, `share_chg_err=6.66e-16`, `contrib_err=0.00e+00`, `min daily trips = 704`).
  - Other 23 months untouched (`gold.market_coverage = 96`, `gold.fact_market_daily = 2924`); `airflow dags list-import-errors` → `No data found`.

---

## Milestone 3 (Step 2) — Live Page 5 (`Data Engineering Control Panel`)

**Goal:** Wire pure infrastructure & pipeline observability read-only to MinIO, PostgreSQL (`nyc_mobility` + `airflow`), and mounted Airflow task logs — zero business/analytics metrics.

### Files Created (in exact hand-coding order)

#### 34. `src/dashboard/pipeline_telemetry.py`
- Host-safe MinIO endpoint resolution (rewrites Docker-only `http://minio:9000` → `http://localhost:9000` unless `HOST_MINIO_ENDPOINT` is set); installed `boto3` on host Python.
- `@st.cache_data` read-only telemetry helpers: `get_service_health()`, `scan_minio_bronze_and_silver()` (separates `.parquet` from `_delta_log`, tracks per-year Silver GB, plus `file_control` and `quarantine_trips`), `load_bronze_silver_gold_counts()` (outer-joins all 4 `gold.*_coverage` tables), `load_postgres_gold_storage()` (`pg_class` + `pg_namespace`), `load_airflow_telemetry()` (`airflow` DB + `dags/*.py` fallback), and `read_airflow_task_log()` (path-guarded tail reader).

#### 35. `src/dashboard/page5_pipeline_health.py`
- Preserves approved layout: live service health pills (`MinIO`, `Postgres Gold`, `Airflow`, `LIVE TELEMETRY`), `Year` filter & `Refresh Telemetry`, 4 KPI cards, Storage Reduction Funnel + `ProgressColumn` **Gold Mart Row Compression Scorecard**, outer-joined Ingestion Inventory Matrix (shows `2026-10` Bronze-only missing `fhv` honestly), and 4 tabs (`Bronze Report`, `Silver Report`, `Gold Report`, `Airflow & Logs`).
- **Verified live (`AppTest`, `0` exceptions, `0` warnings, `All`/`2024`/`2025`/`2026`):** `MinIO`, `Postgres Gold`, and `Airflow` all `True`; `103` Bronze files (`13.95 GB`), `18.43 GB` Silver Parquet (`8.57` / `9.10` / `0.77 GB` by year), `1,472.22 MB` (`1.44 GB`) Gold across `13` objects (`89.7%` reduction), `643.53M` eligible rows (`25` months, `0.0002%` quarantined), `4/4` Airflow runs `success`, live task log tail working. Running on `http://localhost:8509`.

---

## Quick Command Cheat Sheet (Run in `~/Development/nyc-mobility-lakehouse`)

```bash
# Check container health
docker compose ps -a

# View logs for a service
docker compose logs -f airflow-scheduler

# Stop stack safely (keeps Postgres DBs & MinIO buckets)
docker compose down

# Start stack again
docker compose up -d

# Rebuild ONLY when Dockerfile or requirements.txt changes
docker compose up -d --build

# WARNING: never add -v unless you intentionally want to wipe all data!
```

---

## Journal Update Log
- **2026-12-25:** Wired live Page 5 (`src/dashboard/pipeline_telemetry.py`, `src/dashboard/page5_pipeline_health.py`) to MinIO, PostgreSQL (`nyc_mobility` + `airflow`), and `./logs/`, installed host `boto3`, and verified via `AppTest` (`0` exceptions, `0` warnings, all 3 services healthy, `103` Bronze files / `13.95 GB`, `18.43 GB` Silver, `1.44 GB` Gold, `643.53M` eligible rows, `4/4` Airflow runs `success`). Running on `http://localhost:8509`.
- **2026-12-25:** Added Airflow `Param` (`year_month`, `type=["string", "null"]`, regex `^$|^\d{4}-(0[1-9]|1[0-2])$`) to `dags/nyc_tlc_monthly_etl.py` and updated `target_month` Jinja fallback (`params.year_month or dag_run.conf.get('year_month') or data_interval_end.subtract(months=2)`). Verified `0` import errors, valid/invalid month validation (`2026-01` OK, `2026-13` rejected), and Airflow 2.10.4 trigger UI form (`views.py:2157`).
- **2026-12-25:** Updated `download_tlc.py` (added `expected_bronze_key()`, MinIO pre-scrape fast path, returned `summary`, optional `--fail-if-missing`), added `--month` incremental mode (`ym_bounds()`) to `build_market_landscape.py`, and updated `dags/nyc_tlc_monthly_etl.py` so all 4 Gold builders run incrementally with `--month`. Verified inside `airflow-scheduler`: `2026-01` scrape skipped, `2024-01` incremental load (`4` coverage, `124` daily fact rows) passed **`6/6` gates**, other 23 months preserved (`96` / `2,924`), `0` DAG import errors.
- **2026-12-25:** Upgraded `dags/nyc_tlc_monthly_etl.py` to full 8-task end-to-end medallion DAG (Bronze → `ShortCircuitOperator` → Silver → Market → Geo → Temporal → Financial → `ANALYZE gold.*`), `0` import errors, `check_all_4_bronze_files` verified on MinIO (`2026-01` ready, `2029-12` skipped).
- **2026-12-24:** Built lean Page 4 Gold Mart (`init_financial_landscape.sql`, `build_financial_landscape.py` — `2024-01` & `2025-01` smoke test `4/4` gates `PASS`) and wired live story-first Page 4 dashboard (`db.py`, `page4_financial_landscape.py`) on `http://localhost:8507` (`5/5` live checks `PASS`, `0` warnings).
- **2026-12-24:** Wired live Streamlit Page 3 dashboard (`db.py`, `page3_temporal_landscape.py`) to `nyc_mobility.gold.*` on `http://localhost:8505`. All 6 UI states, `4/4` live checks (`drift=0.00e+00`), and exact `Jan 2024` ground truth (`Mon 01:00`: `9,218` med / `22,231` mean, `+141.2%`) `PASS` with `0` warnings.
- **2026-12-24:** Built full `2024–2025` Page 3 PostgreSQL Gold Mart (`sql/init_temporal_landscape.sql`, `build_temporal_landscape.py`): **`96/96 READY`**, `9,677,933` zone-hour rows (`1,060 MB`), `mv_temporal_hourly_city` `70,163` rows (`5.6 MB`), `1,408 MB` total DB, and **`6/6` reconciliation gates `PASS`** (`drift=2.84e-14`, caught Spring Forward `02:xx` ghost rows in FHV/HVFHV).
- **2026-12-24:** Wired live Streamlit Page 2 dashboard (`src/dashboard/assets/`, `db.py`, `page2_geo_landscape.py`) to `nyc_mobility.gold.*` on `http://localhost:8504` (independent of `sandbox/`). All 9 UI states & `7/7` live reconciliation checks `PASS` (`drift=0.00e+00`).
- **2026-12-24:** Built full `2024–2025` Page 2 PostgreSQL Gold Mart (`sql/init_geo_landscape.sql`, `build_geo_landscape.py`): **`96/96 READY`**, `3,199,663` route rows (`333 MB` table / `341 MB` DB), and **`6/6` reconciliation gates `PASS`** (`556,313,025` pairs, `drift=1.42e-14`, exact `2024-01` ground-truth match).
- **2026-12-23:** Wired live Streamlit Page 1 dashboard (`src/dashboard/db.py`, `src/dashboard/page1_market_landscape.py`) to `nyc_mobility.gold.*` on `http://localhost:8502` (keeping `sandbox/` untouched on `:8501`). All views/toggles/reconciliation checks verified live.
- **2026-12-23:** Built Milestone 2 Step 2 Page 1 PostgreSQL Gold Data Mart (`sql/init_market_landscape.sql`, `build_market_landscape.py`), loaded `96` coverage + `2,924` daily fact rows in `1m 24s`, and passed all **`6/6` reconciliation gates** (`drift=1.42e-14`, `net_diff=0`, `contrib_err=0.00e+00`).
- **2026-12-23:** Completed full `2024` (`27m 3s`) + `2025` (`31m 8s`) Silver Delta builds: **`96/96 READY`**, **`616,880,871`** eligible trips (`298,930,128` in 2024, `317,950,743` in 2025), `1,046` quarantined (all `OUTSIDE_MONTH`), `19G` disk free.
- **2026-12-23:** Built Milestone 2 Step 1 Silver Delta layer (`common_rules.py`, `build_silver.py`), fixed non-nullable `processed_at` (`datetime.now(timezone.utc)`), and passed `2024-01` smoke test (`4/4 READY`, `3m 29s`, exact row accounting).
- **2026-12-23:** Backfilled all 22 missing `2024–2025` months via isolated temporary DAG `tmp_backfill_2024_2025` (`22/22 success`, `96/96` files, `13.37 GB` total incl. `2026-01`, `38G` disk free), then deleted the temp DAG file, logs, and `48` Airflow DB rows so `nyc_tlc_monthly_etl` remains spotless.
- **2026-12-22:** Added `profile_hvfhv_columns.py`, generated `docs/hvfhv_column_profile.md` (`10m 57s`, 62.4M rows), and logged all HVFHV findings (Lyft `on_scene`/`originating_base` nulls, 5–6 min median negative waits, `2026-01` Uber fare spike, spotless Y/N flags). Phase 1 Discovery complete across all 4 services.
- **2026-12-22:** Added `profile_fhv_columns.py`, generated `docs/fhv_column_profile.md` (`1m 3s`), and logged FHV findings (`dropOff_datetime` typo years, 100% null `SR_Flag`, 4-way zone matrix, and `Affiliated_base_number` blank/casing/null drift).
- **2026-12-22:** Added `profile_green_columns.py`, generated `docs/green_column_profile.md` (`52s`), and logged Green Taxi findings (`payment_type IS NULL` pattern, `VendorID = 6` arrival in `2026-01`, 100% null `ehail_fee`, 24h duration tail).
- **2026-12-22:** Added `profile_yellow_columns.py`, generated `docs/yellow_column_profile.md` (`1m 46s`), and uncovered that `VendorID = 7` accounts for `44,705` / `45,070` zero-duration rows in `2026-01` (real paid trips, not garbage!).
- **2026-12-22:** Updated `spark_session.py` (`local[2]`, explicit `SPARK_PACKAGES`, `ERROR` log level), added `profile_bronze.py`, generated `docs/bronze_profile_report.md` (`2m 1s`), and logged all 6 inconsistency-category findings (including Yellow `dur<=0s` spike to `45,070` in `2026-01`, negative CBD fees, Green `13.44%` null payments, and HVFHV `neg_base_fare` jump to `29,965`).
- **2026-12-22:** Logged Phase 1 pilot profiler execution (`2m 31s`, `79,178,998` rows profiled, `logs/pilot_profile_report.json` saved) and captured all real schema drift and data quality findings for Silver design.
- **2026-12-22:** Created journal documenting Phase 0 (Infra & Docker fixes), Phase 0.5 (Bronze ingestion & DAG + 12 pilot files verified in MinIO), and Phase 1 (Spark session factory & pilot profiler ready to run).
