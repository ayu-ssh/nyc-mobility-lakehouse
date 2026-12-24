-- ============================================================================
-- Page 1: Market Landscape — PostgreSQL Gold Data Mart
-- Tables: dim_service, dim_date, fact_market_daily, market_coverage
-- Functions: market_period, market_compare, market_history
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Service Dimension (Strictly 4 NYC TLC Services; never stores 'ALL')
CREATE TABLE IF NOT EXISTS gold.dim_service (
    service_code   VARCHAR(10) PRIMARY KEY,
    service_name   VARCHAR(40) NOT NULL,
    service_group  VARCHAR(15) NOT NULL CHECK (service_group IN ('Taxi', 'For-Hire')),
    display_order  SMALLINT    NOT NULL UNIQUE
);

INSERT INTO gold.dim_service (service_code, service_name, service_group, display_order) VALUES
    ('HVFHV',  'High-Volume FHV (Uber/Lyft)', 'For-Hire', 1),
    ('YELLOW', 'Yellow Taxi',                 'Taxi',     2),
    ('FHV',    'Standard FHV',                'For-Hire', 3),
    ('GREEN',  'Green Taxi',                  'Taxi',     4)
ON CONFLICT (service_code) DO NOTHING;

-- 2. Dense Calendar Dimension (2023-01-01 through 2027-12-31, zero gaps)
CREATE TABLE IF NOT EXISTS gold.dim_date (
    pickup_date    DATE        PRIMARY KEY,
    year_num       SMALLINT    NOT NULL,
    quarter_num    SMALLINT    NOT NULL CHECK (quarter_num BETWEEN 1 AND 4),
    month_num      SMALLINT    NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    year_month     CHAR(7)     NOT NULL,
    month_start    DATE        NOT NULL,
    quarter_start  DATE        NOT NULL,
    year_start     DATE        NOT NULL,
    CHECK (month_start = DATE_TRUNC('month', pickup_date)::DATE)
);

INSERT INTO gold.dim_date (
    pickup_date, year_num, quarter_num, month_num, year_month,
    month_start, quarter_start, year_start
)
SELECT
    d::DATE,
    EXTRACT(YEAR FROM d)::SMALLINT,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TO_CHAR(d, 'YYYY-MM'),
    DATE_TRUNC('month', d)::DATE,
    DATE_TRUNC('quarter', d)::DATE,
    DATE_TRUNC('year', d)::DATE
FROM GENERATE_SERIES('2023-01-01'::DATE, '2027-12-31'::DATE, INTERVAL '1 day') AS d
ON CONFLICT (pickup_date) DO NOTHING;

-- 3. Daily Market Fact Table (1 additive measure: recorded_trips)
CREATE TABLE IF NOT EXISTS gold.fact_market_daily (
    pickup_date     DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code    VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    recorded_trips  BIGINT      NOT NULL CHECK (recorded_trips >= 0),
    PRIMARY KEY (pickup_date, service_code)
);

CREATE INDEX IF NOT EXISTS idx_fact_market_daily_service
    ON gold.fact_market_daily (service_code, pickup_date);

-- 4. Monthly Release & Audit Control Table (Never joined inside daily volume sums)
CREATE TABLE IF NOT EXISTS gold.market_coverage (
    source_month        CHAR(7)     NOT NULL,
    service_code        VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    source_file         TEXT        NOT NULL,
    source_rows         BIGINT      NOT NULL CHECK (source_rows >= 0),
    bad_pickup_rows     BIGINT      NOT NULL CHECK (bad_pickup_rows >= 0),
    outside_month_rows  BIGINT      NOT NULL CHECK (outside_month_rows >= 0),
    void_rows           BIGINT      NOT NULL CHECK (void_rows >= 0),
    eligible_rows       BIGINT      NOT NULL CHECK (eligible_rows >= 0),
    negative_total_rows BIGINT      NULL     CHECK (negative_total_rows IS NULL OR negative_total_rows >= 0),
    expected_days       SMALLINT    NOT NULL CHECK (expected_days BETWEEN 28 AND 31),
    observed_days       SMALLINT    NOT NULL CHECK (observed_days BETWEEN 0 AND 31),
    status              VARCHAR(15) NOT NULL CHECK (status IN ('MISSING', 'UNBALANCED', 'DAY_GAP', 'HELD', 'READY')),
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_month, service_code),
    CHECK (
        status <> 'READY'
        OR (
            observed_days = expected_days
            AND source_rows = bad_pickup_rows + outside_month_rows + void_rows + eligible_rows
        )
    )
);

-- ============================================================================
-- Query Function 1: gold.market_period(p_start, p_end)
-- Returns 4 service rows + 1 synthetic 'ALL' row with exact float-safe math.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.market_period(p_start DATE, p_end DATE)
RETURNS TABLE (
    service_code     TEXT,
    service_name     TEXT,
    service_group    TEXT,
    display_order    INT,
    recorded_trips   BIGINT,
    calendar_days    INT,
    avg_daily_trips  DOUBLE PRECISION,
    share_pct        DOUBLE PRECISION,
    is_complete      BOOLEAN
)
LANGUAGE sql
STABLE
AS $$
    WITH cal AS (
        SELECT COUNT(*)::INT AS calendar_days
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    ),
    fact_window AS (
        SELECT f.service_code, f.recorded_trips
        FROM gold.fact_market_daily f
        WHERE f.pickup_date BETWEEN p_start AND p_end
    ),
    coverage_check AS (
        SELECT
            c.calendar_days,
            COUNT(fw.recorded_trips)::INT AS observed_fact_rows,
            (c.calendar_days > 0 AND COUNT(fw.recorded_trips) = 4 * c.calendar_days) AS is_complete,
            COALESCE(SUM(fw.recorded_trips), 0)::BIGINT AS market_total
        FROM cal c
        LEFT JOIN fact_window fw ON TRUE
        GROUP BY c.calendar_days
    ),
    per_service AS (
        SELECT
            s.service_code::TEXT AS service_code,
            s.service_name::TEXT AS service_name,
            s.service_group::TEXT AS service_group,
            s.display_order::INT AS display_order,
            COALESCE(SUM(fw.recorded_trips), 0)::BIGINT AS recorded_trips
        FROM gold.dim_service s
        LEFT JOIN fact_window fw ON fw.service_code = s.service_code
        GROUP BY s.service_code, s.service_name, s.service_group, s.display_order
    ),
    combined AS (
        SELECT * FROM per_service
        UNION ALL
        SELECT
            'ALL'::TEXT,
            'All Services'::TEXT,
            'Total'::TEXT,
            99::INT,
            COALESCE(SUM(recorded_trips), 0)::BIGINT
        FROM per_service
    )
    SELECT
        cmb.service_code,
        cmb.service_name,
        cmb.service_group,
        cmb.display_order,
        cmb.recorded_trips,
        cc.calendar_days,
        CASE
            WHEN cc.is_complete THEN cmb.recorded_trips::DOUBLE PRECISION / NULLIF(cc.calendar_days, 0)
            ELSE NULL
        END AS avg_daily_trips,
        CASE
            WHEN cc.is_complete AND cc.market_total > 0 THEN
                100.0::DOUBLE PRECISION * cmb.recorded_trips::DOUBLE PRECISION / NULLIF(cc.market_total, 0)
            ELSE NULL
        END AS share_pct,
        cc.is_complete
    FROM combined cmb
    CROSS JOIN coverage_check cc
    ORDER BY cmb.display_order;
$$;

-- ============================================================================
-- Query Function 2: gold.market_compare(curr_start, curr_end, base_start, base_end)
-- Compares any current range against any baseline range (or NULL baseline).
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.market_compare(
    p_curr_start DATE,
    p_curr_end   DATE,
    p_base_start DATE DEFAULT NULL,
    p_base_end   DATE DEFAULT NULL
)
RETURNS TABLE (
    service_code           TEXT,
    service_name           TEXT,
    service_group          TEXT,
    display_order          INT,
    recorded_trips         BIGINT,
    prior_trips            BIGINT,
    calendar_days          INT,
    prior_calendar_days    INT,
    avg_daily_trips        DOUBLE PRECISION,
    prior_avg_daily_trips  DOUBLE PRECISION,
    net_trips              BIGINT,
    trip_growth_pct        DOUBLE PRECISION,
    daily_growth_pct       DOUBLE PRECISION,
    share_pct              DOUBLE PRECISION,
    prior_share_pct        DOUBLE PRECISION,
    share_change_pp        DOUBLE PRECISION,
    contribution_pp        DOUBLE PRECISION,
    curr_is_complete       BOOLEAN,
    base_is_complete       BOOLEAN,
    is_complete            BOOLEAN
)
LANGUAGE sql
STABLE
AS $$
    WITH curr AS (
        SELECT * FROM gold.market_period(p_curr_start, p_curr_end)
    ),
    base AS (
        SELECT * FROM gold.market_period(p_base_start, p_base_end)
        WHERE p_base_start IS NOT NULL AND p_base_end IS NOT NULL
    ),
    prior_market AS (
        SELECT
            MAX(CASE WHEN b.service_code = 'ALL' THEN b.recorded_trips END) AS prior_all_trips
        FROM base b
    )
    SELECT
        c.service_code,
        c.service_name,
        c.service_group,
        c.display_order,
        c.recorded_trips,
        CASE WHEN b.is_complete THEN b.recorded_trips ELSE NULL END AS prior_trips,
        c.calendar_days,
        CASE WHEN b.is_complete THEN b.calendar_days ELSE NULL END AS prior_calendar_days,
        c.avg_daily_trips,
        CASE WHEN b.is_complete THEN b.avg_daily_trips ELSE NULL END AS prior_avg_daily_trips,
        CASE
            WHEN c.is_complete AND COALESCE(b.is_complete, FALSE)
            THEN (c.recorded_trips - b.recorded_trips)::BIGINT
            ELSE NULL
        END AS net_trips,
        CASE
            WHEN c.is_complete AND COALESCE(b.is_complete, FALSE)
            THEN 100.0::DOUBLE PRECISION * (c.recorded_trips - b.recorded_trips)::DOUBLE PRECISION
                 / NULLIF(b.recorded_trips, 0)
            ELSE NULL
        END AS trip_growth_pct,
        CASE
            WHEN c.is_complete AND COALESCE(b.is_complete, FALSE)
            THEN 100.0::DOUBLE PRECISION * (c.avg_daily_trips - b.avg_daily_trips)
                 / NULLIF(b.avg_daily_trips, 0)
            ELSE NULL
        END AS daily_growth_pct,
        c.share_pct,
        CASE WHEN b.is_complete THEN b.share_pct ELSE NULL END AS prior_share_pct,
        CASE
            WHEN c.is_complete AND COALESCE(b.is_complete, FALSE)
            THEN c.share_pct - b.share_pct
            ELSE NULL
        END AS share_change_pp,
        CASE
            WHEN c.is_complete AND COALESCE(b.is_complete, FALSE)
            THEN 100.0::DOUBLE PRECISION * (c.recorded_trips - b.recorded_trips)::DOUBLE PRECISION
                 / NULLIF(pm.prior_all_trips, 0)
            ELSE NULL
        END AS contribution_pp,
        c.is_complete AS curr_is_complete,
        COALESCE(b.is_complete, FALSE) AS base_is_complete,
        (c.is_complete AND COALESCE(b.is_complete, FALSE)) AS is_complete
    FROM curr c
    LEFT JOIN base b ON b.service_code = c.service_code
    CROSS JOIN prior_market pm
    ORDER BY c.display_order;
$$;

-- ============================================================================
-- Query Function 3: gold.market_history(p_grain, p_start, p_end)
-- p_grain: 'month', 'quarter', or 'year'
-- Emits explicit NULL rows for missing gap buckets so trend lines break cleanly.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.market_history(
    p_grain TEXT,
    p_start DATE,
    p_end   DATE
)
RETURNS TABLE (
    bucket_start     DATE,
    service_code     TEXT,
    service_name     TEXT,
    service_group    TEXT,
    display_order    INT,
    recorded_trips   BIGINT,
    calendar_days    INT,
    avg_daily_trips  DOUBLE PRECISION,
    share_pct        DOUBLE PRECISION,
    daily_index      DOUBLE PRECISION,
    base_period      DATE,
    is_partial       BOOLEAN,
    is_complete      BOOLEAN
)
LANGUAGE sql
STABLE
AS $$
    WITH window_dates AS (
        SELECT
            d.pickup_date,
            CASE LOWER(p_grain)
                WHEN 'year'    THEN d.year_start
                WHEN 'quarter' THEN d.quarter_start
                ELSE d.month_start
            END AS bucket_start
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    ),
    full_buckets AS (
        SELECT
            CASE LOWER(p_grain)
                WHEN 'year'    THEN d.year_start
                WHEN 'quarter' THEN d.quarter_start
                ELSE d.month_start
            END AS bucket_start,
            COUNT(*)::INT AS full_bucket_days
        FROM gold.dim_date d
        GROUP BY 1
    ),
    buckets AS (
        SELECT
            wd.bucket_start,
            COUNT(*)::INT AS calendar_days,
            (COUNT(*) < fb.full_bucket_days) AS is_partial
        FROM window_dates wd
        JOIN full_buckets fb ON fb.bucket_start = wd.bucket_start
        GROUP BY wd.bucket_start, fb.full_bucket_days
    ),
    fact_bucket_counts AS (
        SELECT
            wd.bucket_start,
            f.service_code,
            COUNT(*)::INT AS fact_rows,
            SUM(f.recorded_trips)::BIGINT AS recorded_trips
        FROM window_dates wd
        JOIN gold.fact_market_daily f ON f.pickup_date = wd.pickup_date
        GROUP BY wd.bucket_start, f.service_code
    ),
    bucket_status AS (
        SELECT
            b.bucket_start,
            b.calendar_days,
            b.is_partial,
            (COALESCE(SUM(fbc.fact_rows), 0) = 4 * b.calendar_days) AS is_complete,
            COALESCE(SUM(fbc.recorded_trips), 0)::BIGINT AS market_total
        FROM buckets b
        LEFT JOIN fact_bucket_counts fbc ON fbc.bucket_start = b.bucket_start
        GROUP BY b.bucket_start, b.calendar_days, b.is_partial
    ),
    all_services AS (
        SELECT service_code::TEXT, service_name::TEXT, service_group::TEXT, display_order::INT
        FROM gold.dim_service
        UNION ALL
        SELECT 'ALL'::TEXT, 'All Services'::TEXT, 'Total'::TEXT, 99::INT
    ),
    series AS (
        SELECT
            bs.bucket_start,
            svc.service_code,
            svc.service_name,
            svc.service_group,
            svc.display_order,
            bs.calendar_days,
            bs.is_partial,
            bs.is_complete,
            CASE
                WHEN NOT bs.is_complete THEN NULL
                WHEN svc.service_code = 'ALL' THEN bs.market_total
                ELSE COALESCE(fbc.recorded_trips, 0)::BIGINT
            END AS recorded_trips,
            CASE
                WHEN NOT bs.is_complete THEN NULL
                WHEN svc.service_code = 'ALL' THEN bs.market_total::DOUBLE PRECISION / NULLIF(bs.calendar_days, 0)
                ELSE COALESCE(fbc.recorded_trips, 0)::DOUBLE PRECISION / NULLIF(bs.calendar_days, 0)
            END AS avg_daily_trips,
            CASE
                WHEN NOT bs.is_complete OR bs.market_total = 0 THEN NULL
                WHEN svc.service_code = 'ALL' THEN 100.0::DOUBLE PRECISION
                ELSE 100.0::DOUBLE PRECISION * COALESCE(fbc.recorded_trips, 0)::DOUBLE PRECISION
                     / NULLIF(bs.market_total, 0)
            END AS share_pct
        FROM bucket_status bs
        CROSS JOIN all_services svc
        LEFT JOIN fact_bucket_counts fbc
            ON fbc.bucket_start = bs.bucket_start
           AND fbc.service_code = svc.service_code
    ),
    base_choice AS (
        SELECT COALESCE(
            MIN(bucket_start) FILTER (WHERE is_complete AND NOT is_partial),
            MIN(bucket_start) FILTER (WHERE is_complete)
        ) AS base_period
        FROM bucket_status
    ),
    base_values AS (
        SELECT s.service_code, s.avg_daily_trips AS base_avg_daily
        FROM series s
        JOIN base_choice bc ON s.bucket_start = bc.base_period
    )
    SELECT
        s.bucket_start,
        s.service_code,
        s.service_name,
        s.service_group,
        s.display_order,
        s.recorded_trips,
        s.calendar_days,
        s.avg_daily_trips,
        s.share_pct,
        CASE
            WHEN s.is_complete THEN 100.0::DOUBLE PRECISION * s.avg_daily_trips / NULLIF(bv.base_avg_daily, 0)
            ELSE NULL
        END AS daily_index,
        bc.base_period,
        s.is_partial,
        s.is_complete
    FROM series s
    CROSS JOIN base_choice bc
    LEFT JOIN base_values bv ON bv.service_code = s.service_code
    ORDER BY s.bucket_start, s.display_order;
$$;
