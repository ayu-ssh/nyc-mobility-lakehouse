-- ============================================================================
-- Page 2: Geographical Landscape — PostgreSQL Gold Data Mart (Monthly Grain)
-- Reuses: gold.dim_date, gold.dim_service (from Page 1)
-- Adds:   gold.dim_location, gold.fact_geo_monthly, gold.geo_coverage
-- Views/Functions: geo_summary, geo_endpoint_activity, geo_service_flow,
--                  geo_borough_od, geo_balance
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Location Dimension (Official TLC Taxi Zones + 2 Internal Placeholders)
CREATE TABLE IF NOT EXISTS gold.dim_location (
    location_key     INTEGER      PRIMARY KEY,
    tlc_location_id  INTEGER      NULL UNIQUE,
    borough          VARCHAR(30)  NOT NULL,
    zone_name        VARCHAR(80)  NOT NULL,
    service_zone     VARCHAR(30)  NULL,
    geo_status       VARCHAR(15)  NOT NULL
        CHECK (geo_status IN ('NYC_VALID', 'EWR', 'UNKNOWN', 'OUTSIDE_NYC', 'MISSING', 'UNMAPPED')),
    airport_code     VARCHAR(5)   NULL
        CHECK (airport_code IS NULL OR airport_code IN ('JFK', 'LGA', 'EWR')),
    is_nyc           BOOLEAN      NOT NULL,
    CHECK (is_nyc = (geo_status = 'NYC_VALID'))
);

-- 2. Monthly Geographical Fact Table (Every Silver-eligible trip retained)
CREATE TABLE IF NOT EXISTS gold.fact_geo_monthly (
    month_start     DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code    VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    pickup_key      INTEGER     NOT NULL REFERENCES gold.dim_location(location_key),
    dropoff_key     INTEGER     NOT NULL REFERENCES gold.dim_location(location_key),
    recorded_trips  BIGINT      NOT NULL CHECK (recorded_trips > 0),
    PRIMARY KEY (month_start, service_code, pickup_key, dropoff_key),
    CHECK (month_start = DATE_TRUNC('month', month_start)::DATE)
);

-- 3. Monthly Geographical Coverage & Audit Table (Never joined to route facts)
CREATE TABLE IF NOT EXISTS gold.geo_coverage (
    source_month          CHAR(7)     NOT NULL,
    month_start           DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code          VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    eligible_rows         BIGINT      NOT NULL CHECK (eligible_rows >= 0),
    both_valid_rows       BIGINT      NOT NULL CHECK (both_valid_rows >= 0),
    pickup_only_rows      BIGINT      NOT NULL CHECK (pickup_only_rows >= 0),
    dropoff_only_rows     BIGINT      NOT NULL CHECK (dropoff_only_rows >= 0),
    neither_valid_rows    BIGINT      NOT NULL CHECK (neither_valid_rows >= 0),
    unmapped_pickup_rows  BIGINT      NOT NULL DEFAULT 0 CHECK (unmapped_pickup_rows >= 0),
    unmapped_dropoff_rows BIGINT      NOT NULL DEFAULT 0 CHECK (unmapped_dropoff_rows >= 0),
    lookup_version        VARCHAR(40) NOT NULL,
    status                VARCHAR(15) NOT NULL CHECK (status IN ('PENDING', 'BLOCKED', 'READY')),
    failure_reason        TEXT        NULL,
    processed_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_month, service_code),
    CHECK (month_start = DATE_TRUNC('month', month_start)::DATE),
    CHECK (
        status <> 'READY'
        OR eligible_rows = both_valid_rows + pickup_only_rows + dropoff_only_rows + neither_valid_rows
    )
);

-- ============================================================================
-- Query 1: gold.geo_summary(p_start, p_end, p_services)
-- Powers Snapshot Cards & FHV Coverage Warning (1 row per service + 'ALL').
-- Coverage is always computed BEFORE filtering to any borough or zone.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.geo_summary(
    p_start    DATE,
    p_end      DATE,
    p_services TEXT[] DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    service_code            TEXT,
    service_name            TEXT,
    display_order           INT,
    eligible_rows           BIGINT,
    mapped_pickups          BIGINT,
    mapped_dropoffs         BIGINT,
    nyc_pairs               BIGINT,
    inter_borough_trips     BIGINT,
    intra_borough_trips     BIGINT,
    pickup_coverage_pct     DOUBLE PRECISION,
    dropoff_coverage_pct    DOUBLE PRECISION,
    pair_coverage_pct       DOUBLE PRECISION,
    inter_borough_share_pct DOUBLE PRECISION,
    calendar_days           INT,
    is_complete             BOOLEAN
)
LANGUAGE sql
STABLE
AS $$
    WITH months AS (
        SELECT DISTINCT d.month_start
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    ),
    cal AS (
        SELECT
            COUNT(d.pickup_date)::INT AS calendar_days,
            (SELECT COUNT(*)::INT FROM months) AS expected_months
        FROM gold.dim_date d
        JOIN months m ON m.month_start = d.month_start
    ),
    release_check AS (
        -- Upstream check always verifies ALL 4 services regardless of UI service filter
        SELECT
            c.calendar_days,
            (
                c.expected_months > 0
                AND COUNT(*) FILTER (WHERE gc.status = 'READY') = 4 * c.expected_months
            ) AS is_complete
        FROM cal c
        LEFT JOIN months m ON TRUE
        LEFT JOIN gold.geo_coverage gc ON gc.month_start = m.month_start
        GROUP BY c.calendar_days, c.expected_months
    ),
    per_service AS (
        SELECT
            s.service_code::TEXT AS service_code,
            s.service_name::TEXT AS service_name,
            s.display_order::INT AS display_order,
            COALESCE(SUM(f.recorded_trips), 0)::BIGINT AS eligible_rows,
            COALESCE(SUM(f.recorded_trips) FILTER (WHERE p.is_nyc), 0)::BIGINT AS mapped_pickups,
            COALESCE(SUM(f.recorded_trips) FILTER (WHERE d.is_nyc), 0)::BIGINT AS mapped_dropoffs,
            COALESCE(SUM(f.recorded_trips) FILTER (WHERE p.is_nyc AND d.is_nyc), 0)::BIGINT AS nyc_pairs,
            COALESCE(
                SUM(f.recorded_trips) FILTER (WHERE p.is_nyc AND d.is_nyc AND p.borough <> d.borough),
                0
            )::BIGINT AS inter_borough_trips,
            COALESCE(
                SUM(f.recorded_trips) FILTER (WHERE p.is_nyc AND d.is_nyc AND p.borough = d.borough),
                0
            )::BIGINT AS intra_borough_trips
        FROM gold.dim_service s
        LEFT JOIN gold.fact_geo_monthly f
               ON f.service_code = s.service_code
              AND f.month_start IN (SELECT month_start FROM months)
        LEFT JOIN gold.dim_location p ON p.location_key = f.pickup_key
        LEFT JOIN gold.dim_location d ON d.location_key = f.dropoff_key
        WHERE s.service_code = ANY(p_services)
        GROUP BY s.service_code, s.service_name, s.display_order
    ),
    combined AS (
        SELECT * FROM per_service
        UNION ALL
        SELECT
            'ALL'::TEXT,
            'Selected Services'::TEXT,
            99::INT,
            COALESCE(SUM(eligible_rows), 0)::BIGINT,
            COALESCE(SUM(mapped_pickups), 0)::BIGINT,
            COALESCE(SUM(mapped_dropoffs), 0)::BIGINT,
            COALESCE(SUM(nyc_pairs), 0)::BIGINT,
            COALESCE(SUM(inter_borough_trips), 0)::BIGINT,
            COALESCE(SUM(intra_borough_trips), 0)::BIGINT
        FROM per_service
    )
    SELECT
        c.service_code,
        c.service_name,
        c.display_order,
        c.eligible_rows,
        c.mapped_pickups,
        c.mapped_dropoffs,
        c.nyc_pairs,
        c.inter_borough_trips,
        c.intra_borough_trips,
        100.0::DOUBLE PRECISION * c.mapped_pickups / NULLIF(c.eligible_rows, 0),
        100.0::DOUBLE PRECISION * c.mapped_dropoffs / NULLIF(c.eligible_rows, 0),
        100.0::DOUBLE PRECISION * c.nyc_pairs / NULLIF(c.eligible_rows, 0),
        100.0::DOUBLE PRECISION * c.inter_borough_trips / NULLIF(c.nyc_pairs, 0),
        rc.calendar_days,
        rc.is_complete
    FROM combined c
    CROSS JOIN release_check rc
    ORDER BY c.display_order;
$$;

-- ============================================================================
-- Query 2: gold.geo_endpoint_activity(...)
-- Powers Interactive NYC Map & Ranked Horizontal Bars (Pickups P or Dropoffs D).
-- Preserves full parent denominator (All NYC or selected Borough) before Top N.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.geo_endpoint_activity(
    p_start    DATE,
    p_end      DATE,
    p_endpoint TEXT   DEFAULT 'pickup',   -- 'pickup' or 'dropoff'
    p_level    TEXT   DEFAULT 'borough',  -- 'borough' or 'zone'
    p_borough  TEXT   DEFAULT NULL,       -- NULL = All NYC, or specific borough name
    p_services TEXT[] DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    area_key        INT,
    area_name       TEXT,
    borough         TEXT,
    recorded_trips  BIGINT,
    calendar_days   INT,
    avg_daily_trips DOUBLE PRECISION,
    geo_share_pct   DOUBLE PRECISION
)
LANGUAGE sql
STABLE
AS $$
    WITH months AS (
        SELECT DISTINCT d.month_start
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    ),
    cal AS (
        SELECT COUNT(d.pickup_date)::INT AS calendar_days
        FROM gold.dim_date d
        JOIN months m ON m.month_start = d.month_start
    ),
    mapped AS (
        SELECT
            loc.location_key,
            loc.zone_name::TEXT AS zone_name,
            loc.borough::TEXT   AS borough,
            SUM(f.recorded_trips)::BIGINT AS recorded_trips
        FROM gold.fact_geo_monthly f
        JOIN gold.dim_location loc
          ON loc.location_key = CASE
                WHEN LOWER(p_endpoint) = 'dropoff' THEN f.dropoff_key
                ELSE f.pickup_key
             END
        WHERE f.month_start IN (SELECT month_start FROM months)
          AND f.service_code = ANY(p_services)
          AND loc.is_nyc = TRUE
          AND (p_borough IS NULL OR loc.borough = p_borough)
        GROUP BY loc.location_key, loc.zone_name, loc.borough
    ),
    grouped AS (
        SELECT
            CASE WHEN LOWER(p_level) = 'zone' THEN m.location_key ELSE NULL END AS area_key,
            CASE WHEN LOWER(p_level) = 'zone' THEN m.zone_name    ELSE m.borough END AS area_name,
            m.borough,
            SUM(m.recorded_trips)::BIGINT AS recorded_trips
        FROM mapped m
        GROUP BY 1, 2, 3
    ),
    parent_tot AS (
        SELECT COALESCE(SUM(recorded_trips), 0)::BIGINT AS total_mapped
        FROM grouped
    )
    SELECT
        g.area_key,
        g.area_name,
        g.borough,
        g.recorded_trips,
        c.calendar_days,
        g.recorded_trips::DOUBLE PRECISION / NULLIF(c.calendar_days, 0) AS avg_daily_trips,
        100.0::DOUBLE PRECISION * g.recorded_trips::DOUBLE PRECISION
            / NULLIF(pt.total_mapped, 0) AS geo_share_pct
    FROM grouped g
    CROSS JOIN cal c
    CROSS JOIN parent_tot pt
    ORDER BY g.recorded_trips DESC, g.area_key ASC NULLS LAST, g.area_name ASC;
$$;

-- ============================================================================
-- Query 3: gold.geo_service_flow(...)
-- Powers Row 3 Left: Sankey Flow Diagram (Service -> Borough or Service -> Zone).
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.geo_service_flow(
    p_start    DATE,
    p_end      DATE,
    p_endpoint TEXT   DEFAULT 'pickup',
    p_borough  TEXT   DEFAULT NULL,
    p_services TEXT[] DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    service_code   TEXT,
    service_name   TEXT,
    area_key       INT,
    area_name      TEXT,
    borough        TEXT,
    recorded_trips BIGINT
)
LANGUAGE sql
STABLE
AS $$
    WITH months AS (
        SELECT DISTINCT d.month_start
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    )
    SELECT
        s.service_code::TEXT AS service_code,
        s.service_name::TEXT AS service_name,
        CASE WHEN p_borough IS NOT NULL THEN loc.location_key ELSE NULL END AS area_key,
        CASE WHEN p_borough IS NOT NULL THEN loc.zone_name::TEXT ELSE loc.borough::TEXT END AS area_name,
        loc.borough::TEXT AS borough,
        SUM(f.recorded_trips)::BIGINT AS recorded_trips
    FROM gold.fact_geo_monthly f
    JOIN gold.dim_service s ON s.service_code = f.service_code
    JOIN gold.dim_location loc
      ON loc.location_key = CASE
            WHEN LOWER(p_endpoint) = 'dropoff' THEN f.dropoff_key
            ELSE f.pickup_key
         END
    WHERE f.month_start IN (SELECT month_start FROM months)
      AND f.service_code = ANY(p_services)
      AND loc.is_nyc = TRUE
      AND (p_borough IS NULL OR loc.borough = p_borough)
    GROUP BY s.service_code, s.service_name, 3, 4, loc.borough
    ORDER BY recorded_trips DESC;
$$;

-- ============================================================================
-- Query 4: gold.geo_borough_od(p_start, p_end, p_services)
-- Powers Row 3 Right: 5x5 Borough Origin-Destination Matrix (Complete Pairs B).
-- Row share includes the diagonal (intra-borough trips) in the denominator.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.geo_borough_od(
    p_start    DATE,
    p_end      DATE,
    p_services TEXT[] DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    origin_borough  TEXT,
    dest_borough    TEXT,
    recorded_trips  BIGINT,
    row_share_pct   DOUBLE PRECISION,
    is_same_borough BOOLEAN
)
LANGUAGE sql
STABLE
AS $$
    WITH months AS (
        SELECT DISTINCT d.month_start
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    ),
    od AS (
        SELECT
            p.borough::TEXT AS origin_borough,
            d.borough::TEXT AS dest_borough,
            SUM(f.recorded_trips)::BIGINT AS recorded_trips
        FROM gold.fact_geo_monthly f
        JOIN gold.dim_location p ON p.location_key = f.pickup_key
        JOIN gold.dim_location d ON d.location_key = f.dropoff_key
        WHERE f.month_start IN (SELECT month_start FROM months)
          AND f.service_code = ANY(p_services)
          AND p.is_nyc = TRUE
          AND d.is_nyc = TRUE
        GROUP BY p.borough, d.borough
    ),
    row_totals AS (
        SELECT origin_borough, SUM(recorded_trips)::BIGINT AS origin_total
        FROM od
        GROUP BY origin_borough
    )
    SELECT
        o.origin_borough,
        o.dest_borough,
        o.recorded_trips,
        100.0::DOUBLE PRECISION * o.recorded_trips::DOUBLE PRECISION
            / NULLIF(rt.origin_total, 0) AS row_share_pct,
        (o.origin_borough = o.dest_borough) AS is_same_borough
    FROM od o
    JOIN row_totals rt ON rt.origin_borough = o.origin_borough
    ORDER BY o.origin_borough, o.dest_borough;
$$;

-- ============================================================================
-- Query 5: gold.geo_balance(p_start, p_end, p_level, p_borough, p_services)
-- Powers Net Flow Map Mode (Complete Pairs B only -> citywide sum == 0).
-- Always computes balance against ALL NYC counterparts BEFORE filtering output.
-- ============================================================================
CREATE OR REPLACE FUNCTION gold.geo_balance(
    p_start    DATE,
    p_end      DATE,
    p_level    TEXT   DEFAULT 'borough',  -- 'borough' or 'zone'
    p_borough  TEXT   DEFAULT NULL,
    p_services TEXT[] DEFAULT ARRAY['HVFHV', 'YELLOW', 'FHV', 'GREEN']
)
RETURNS TABLE (
    area_key    INT,
    area_name   TEXT,
    borough     TEXT,
    arrivals    BIGINT,
    departures  BIGINT,
    net_flow    BIGINT
)
LANGUAGE sql
STABLE
AS $$
    WITH months AS (
        SELECT DISTINCT d.month_start
        FROM gold.dim_date d
        WHERE d.pickup_date BETWEEN p_start AND p_end
    ),
    pairs AS (
        SELECT
            CASE WHEN LOWER(p_level) = 'zone' THEN p.location_key ELSE NULL END AS pu_key,
            CASE WHEN LOWER(p_level) = 'zone' THEN p.zone_name::TEXT ELSE p.borough::TEXT END AS pu_name,
            p.borough::TEXT AS pu_borough,
            CASE WHEN LOWER(p_level) = 'zone' THEN d.location_key ELSE NULL END AS do_key,
            CASE WHEN LOWER(p_level) = 'zone' THEN d.zone_name::TEXT ELSE d.borough::TEXT END AS do_name,
            d.borough::TEXT AS do_borough,
            SUM(f.recorded_trips)::BIGINT AS trips
        FROM gold.fact_geo_monthly f
        JOIN gold.dim_location p ON p.location_key = f.pickup_key
        JOIN gold.dim_location d ON d.location_key = f.dropoff_key
        WHERE f.month_start IN (SELECT month_start FROM months)
          AND f.service_code = ANY(p_services)
          AND p.is_nyc = TRUE
          AND d.is_nyc = TRUE
        GROUP BY 1, 2, 3, 4, 5, 6
    ),
    movements AS (
        SELECT pu_key AS area_key, pu_name AS area_name, pu_borough AS borough,
               0::BIGINT AS arrivals, trips AS departures
        FROM pairs
        UNION ALL
        SELECT do_key AS area_key, do_name AS area_name, do_borough AS borough,
               trips AS arrivals, 0::BIGINT AS departures
        FROM pairs
    ),
    balanced AS (
        SELECT
            area_key,
            area_name,
            borough,
            SUM(arrivals)::BIGINT AS arrivals,
            SUM(departures)::BIGINT AS departures,
            (SUM(arrivals) - SUM(departures))::BIGINT AS net_flow
        FROM movements
        GROUP BY area_key, area_name, borough
    )
    SELECT *
    FROM balanced
    WHERE p_borough IS NULL OR borough = p_borough
    ORDER BY net_flow DESC, area_key ASC NULLS LAST;
$$;
