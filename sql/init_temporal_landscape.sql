-- ============================================================================
-- Page 3: Temporal Landscape — PostgreSQL Gold Data Mart (Lean Single-Fact)
-- Reuses: gold.dim_date, gold.dim_service, gold.dim_location
-- Adds:   gold.v_temporal_calendar (View)
--         gold.fact_temporal_hourly (Single Base Fact Table)
--         gold.mv_temporal_hourly_city (Materialized View — fast citywide path)
--         gold.temporal_coverage (Monthly Release & Clock-Slot Audit)
-- Serving Functions:
--         gold.temporal_hourly_series, gold.temporal_daily_series,
--         gold.temporal_pickup_coverage
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Temporal Calendar View (Auto-detects US America/New_York DST transitions)
CREATE OR REPLACE VIEW gold.v_temporal_calendar AS
SELECT
    d.pickup_date,
    d.year_num,
    d.quarter_num,
    d.month_num,
    d.year_month,
    d.month_start,
    d.quarter_start,
    d.year_start,
    EXTRACT(ISODOW FROM d.pickup_date)::SMALLINT AS iso_weekday,
    CASE
        WHEN EXTRACT(ISODOW FROM d.pickup_date) IN (6, 7) THEN 'WEEKEND'
        ELSE 'WEEKDAY'
    END::VARCHAR(10) AS day_type,
    CASE
        WHEN EXTRACT(EPOCH FROM (
            ((d.pickup_date + 1)::TIMESTAMP AT TIME ZONE 'America/New_York')
            - (d.pickup_date::TIMESTAMP AT TIME ZONE 'America/New_York')
        )) < 86400 THEN 'SPRING_FORWARD'
        WHEN EXTRACT(EPOCH FROM (
            ((d.pickup_date + 1)::TIMESTAMP AT TIME ZONE 'America/New_York')
            - (d.pickup_date::TIMESTAMP AT TIME ZONE 'America/New_York')
        )) > 86400 THEN 'FALL_BACK'
        ELSE 'NORMAL'
    END::VARCHAR(16) AS clock_day
FROM gold.dim_date d;

-- 2. Single Base Fact Table (Pickup-only hourly counts; retains all placeholders)
CREATE TABLE IF NOT EXISTS gold.fact_temporal_hourly (
    pickup_date     DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    pickup_hour     SMALLINT    NOT NULL CHECK (pickup_hour BETWEEN 0 AND 23),
    service_code    VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    pickup_key      INTEGER     NOT NULL REFERENCES gold.dim_location(location_key),
    recorded_trips  BIGINT      NOT NULL CHECK (recorded_trips > 0),
    PRIMARY KEY (pickup_date, pickup_hour, service_code, pickup_key)
);

-- Fast index when filtering Page 3 to a specific Taxi Zone or Borough
CREATE INDEX IF NOT EXISTS idx_fact_temporal_hourly_loc_date
    ON gold.fact_temporal_hourly (pickup_key, pickup_date);

-- 3. Citywide Materialized View (~70K rows for 2024-2025; zero duplicate ETL)
CREATE MATERIALIZED VIEW IF NOT EXISTS gold.mv_temporal_hourly_city AS
SELECT
    pickup_date,
    pickup_hour,
    service_code,
    SUM(recorded_trips)::BIGINT AS recorded_trips
FROM gold.fact_temporal_hourly
GROUP BY pickup_date, pickup_hour, service_code
WITH DATA;

CREATE UNIQUE INDEX IF NOT EXISTS idx_mv_temporal_hourly_city_pk
    ON gold.mv_temporal_hourly_city (pickup_date, pickup_hour, service_code);

-- 4. Monthly Temporal Release & Clock-Slot Audit Table
CREATE TABLE IF NOT EXISTS gold.temporal_coverage (
    source_month           CHAR(7)     NOT NULL,
    month_start            DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code           VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    eligible_rows          BIGINT      NOT NULL CHECK (eligible_rows >= 0),
    hourly_rows_sum        BIGINT      NOT NULL CHECK (hourly_rows_sum >= 0),
    mapped_pickup_rows     BIGINT      NOT NULL CHECK (mapped_pickup_rows >= 0),
    expected_days          SMALLINT    NOT NULL CHECK (expected_days BETWEEN 28 AND 31),
    observed_days          SMALLINT    NOT NULL CHECK (observed_days BETWEEN 0 AND 31),
    transition_days        SMALLINT    NOT NULL CHECK (transition_days BETWEEN 0 AND 2),
    expected_clock_slots   INTEGER     NOT NULL CHECK (expected_clock_slots > 0),
    observed_clock_slots   INTEGER     NOT NULL CHECK (observed_clock_slots >= 0),
    unexpected_spring_rows BIGINT      NOT NULL DEFAULT 0 CHECK (unexpected_spring_rows >= 0),
    lookup_version         VARCHAR(40) NOT NULL,
    status                 VARCHAR(15) NOT NULL CHECK (status IN ('PENDING', 'BLOCKED', 'READY')),
    failure_reason         TEXT        NULL,
    processed_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_month, service_code),
    CHECK (month_start = DATE_TRUNC('month', month_start)::DATE),
    CHECK (status <> 'READY' OR eligible_rows = hourly_rows_sum)
);

-- ============================================================================
-- Serving Function 1: gold.temporal_hourly_series(...)
-- Reduces zone-hour data -> compact (pickup_date, pickup_hour, service_code).
-- Auto-routes to gold.mv_temporal_hourly_city when p_geo_scope = 'all'.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.temporal_hourly_series(
    p_start        DATE,
    p_end          DATE,
    p_geo_scope    TEXT    DEFAULT 'all',   -- 'all', 'nyc', 'borough', 'zone'
    p_borough      TEXT    DEFAULT NULL,
    p_location_key INTEGER DEFAULT NULL,
    p_services     TEXT[]  DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    pickup_date     DATE,
    pickup_hour     SMALLINT,
    iso_weekday     SMALLINT,
    day_type        TEXT,
    clock_day       TEXT,
    service_code    TEXT,
    recorded_trips  BIGINT
)
LANGUAGE plpgsql
STABLE
AS $$
#variable_conflict use_column
BEGIN
    IF LOWER(p_geo_scope) = 'all' THEN
        RETURN QUERY
        SELECT
            f.pickup_date,
            f.pickup_hour,
            c.iso_weekday,
            c.day_type::TEXT,
            c.clock_day::TEXT,
            f.service_code::TEXT,
            f.recorded_trips
        FROM gold.mv_temporal_hourly_city f
        JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
        WHERE f.pickup_date BETWEEN p_start AND p_end
          AND f.service_code = ANY(p_services)
        ORDER BY f.pickup_date, f.pickup_hour, f.service_code;
    ELSE
        RETURN QUERY
        SELECT
            f.pickup_date,
            f.pickup_hour,
            c.iso_weekday,
            c.day_type::TEXT,
            c.clock_day::TEXT,
            f.service_code::TEXT,
            SUM(f.recorded_trips)::BIGINT AS recorded_trips
        FROM gold.fact_temporal_hourly f
        JOIN gold.v_temporal_calendar c ON c.pickup_date = f.pickup_date
        JOIN gold.dim_location loc ON loc.location_key = f.pickup_key
        WHERE f.pickup_date BETWEEN p_start AND p_end
          AND f.service_code = ANY(p_services)
          AND (
              (LOWER(p_geo_scope) = 'nyc' AND loc.is_nyc = TRUE)
              OR (LOWER(p_geo_scope) = 'borough' AND loc.is_nyc = TRUE AND loc.borough = p_borough)
              OR (LOWER(p_geo_scope) = 'zone' AND f.pickup_key = p_location_key)
          )
        GROUP BY f.pickup_date, f.pickup_hour, c.iso_weekday, c.day_type, c.clock_day, f.service_code
        ORDER BY f.pickup_date, f.pickup_hour, f.service_code;
    END IF;
END;
$$;

-- ============================================================================
-- Serving Function 2: gold.temporal_daily_series(...)
-- Returns 1 row per RELEASED calendar date (zero-filled for quiet zones,
-- leaving unreleased months absent). Powers Anomaly Calendar & Seasonality.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.temporal_daily_series(
    p_start        DATE,
    p_end          DATE,
    p_geo_scope    TEXT    DEFAULT 'all',
    p_borough      TEXT    DEFAULT NULL,
    p_location_key INTEGER DEFAULT NULL,
    p_services     TEXT[]  DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    pickup_date     DATE,
    month_start     DATE,
    year_num        SMALLINT,
    month_num       SMALLINT,
    iso_weekday     SMALLINT,
    day_type        TEXT,
    clock_day       TEXT,
    recorded_trips  BIGINT
)
LANGUAGE plpgsql
STABLE
AS $$
#variable_conflict use_column
BEGIN
    IF LOWER(p_geo_scope) = 'all' THEN
        RETURN QUERY
        WITH released_months AS (
            SELECT tc.month_start
            FROM gold.temporal_coverage tc
            WHERE tc.status = 'READY'
            GROUP BY tc.month_start
            HAVING COUNT(*) = 4
        ),
        daily_agg AS (
            SELECT f.pickup_date, SUM(f.recorded_trips)::BIGINT AS trips
            FROM gold.mv_temporal_hourly_city f
            WHERE f.pickup_date BETWEEN p_start AND p_end
              AND f.service_code = ANY(p_services)
            GROUP BY f.pickup_date
        )
        SELECT
            c.pickup_date,
            c.month_start,
            c.year_num,
            c.month_num,
            c.iso_weekday,
            c.day_type::TEXT,
            c.clock_day::TEXT,
            COALESCE(da.trips, 0)::BIGINT AS recorded_trips
        FROM gold.v_temporal_calendar c
        JOIN released_months rm ON rm.month_start = c.month_start
        LEFT JOIN daily_agg da ON da.pickup_date = c.pickup_date
        WHERE c.pickup_date BETWEEN p_start AND p_end
        ORDER BY c.pickup_date;
    ELSE
        RETURN QUERY
        WITH released_months AS (
            SELECT tc.month_start
            FROM gold.temporal_coverage tc
            WHERE tc.status = 'READY'
            GROUP BY tc.month_start
            HAVING COUNT(*) = 4
        ),
        daily_agg AS (
            SELECT f.pickup_date, SUM(f.recorded_trips)::BIGINT AS trips
            FROM gold.fact_temporal_hourly f
            JOIN gold.dim_location loc ON loc.location_key = f.pickup_key
            WHERE f.pickup_date BETWEEN p_start AND p_end
              AND f.service_code = ANY(p_services)
              AND (
                  (LOWER(p_geo_scope) = 'nyc' AND loc.is_nyc = TRUE)
                  OR (LOWER(p_geo_scope) = 'borough' AND loc.is_nyc = TRUE AND loc.borough = p_borough)
                  OR (LOWER(p_geo_scope) = 'zone' AND f.pickup_key = p_location_key)
              )
            GROUP BY f.pickup_date
        )
        SELECT
            c.pickup_date,
            c.month_start,
            c.year_num,
            c.month_num,
            c.iso_weekday,
            c.day_type::TEXT,
            c.clock_day::TEXT,
            COALESCE(da.trips, 0)::BIGINT AS recorded_trips
        FROM gold.v_temporal_calendar c
        JOIN released_months rm ON rm.month_start = c.month_start
        LEFT JOIN daily_agg da ON da.pickup_date = c.pickup_date
        WHERE c.pickup_date BETWEEN p_start AND p_end
        ORDER BY c.pickup_date;
    END IF;
END;
$$;

-- ============================================================================
-- Serving Function 3: gold.temporal_pickup_coverage(...)
-- Fast FHV pickup-coverage safeguard computed BEFORE any borough/zone filter.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.temporal_pickup_coverage(
    p_start    DATE,
    p_end      DATE,
    p_services TEXT[] DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    service_code        TEXT,
    service_name        TEXT,
    display_order       INT,
    eligible_rows       BIGINT,
    mapped_pickup_rows  BIGINT,
    pickup_coverage_pct DOUBLE PRECISION
)
LANGUAGE sql
STABLE
AS $$
    WITH per_svc AS (
        SELECT
            s.service_code::TEXT AS service_code,
            s.service_name::TEXT AS service_name,
            s.display_order::INT AS display_order,
            COALESCE(SUM(tc.eligible_rows), 0)::BIGINT AS eligible_rows,
            COALESCE(SUM(tc.mapped_pickup_rows), 0)::BIGINT AS mapped_pickup_rows
        FROM gold.dim_service s
        LEFT JOIN gold.temporal_coverage tc
               ON tc.service_code = s.service_code
              AND tc.status = 'READY'
              AND tc.month_start BETWEEN DATE_TRUNC('month', p_start)::DATE
                                     AND DATE_TRUNC('month', p_end)::DATE
        WHERE s.service_code = ANY(p_services)
        GROUP BY s.service_code, s.service_name, s.display_order
    ),
    combined AS (
        SELECT * FROM per_svc
        UNION ALL
        SELECT
            'ALL'::TEXT,
            'Selected Services'::TEXT,
            99::INT,
            COALESCE(SUM(eligible_rows), 0)::BIGINT,
            COALESCE(SUM(mapped_pickup_rows), 0)::BIGINT
        FROM per_svc
    )
    SELECT
        service_code,
        service_name,
        display_order,
        eligible_rows,
        mapped_pickup_rows,
        100.0::DOUBLE PRECISION * mapped_pickup_rows / NULLIF(eligible_rows, 0) AS pickup_coverage_pct
    FROM combined
    ORDER BY display_order;
$$;
