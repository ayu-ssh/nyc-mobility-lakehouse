-- ============================================================================
-- Page 4: Financial Landscape — Lean PostgreSQL Gold Mart (3 Tables)
-- Reuses: gold.dim_date, gold.dim_service, gold.dim_location
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Monthly Financial Fact (Exact integer cents; supports all 4 dashboard acts)
CREATE TABLE IF NOT EXISTS gold.fact_financial_monthly (
    month_start            DATE             NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code           VARCHAR(10)      NOT NULL REFERENCES gold.dim_service(service_code),
    pickup_borough         VARCHAR(25)      NOT NULL
        CHECK (pickup_borough IN ('Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island', 'Outside / Unmapped')),
    payment_group          VARCHAR(15)      NOT NULL
        CHECK (payment_group IN ('CARD', 'CASH', 'FLEX_EHAIL', 'IN_APP')),
    trip_tier              VARCHAR(15)      NOT NULL
        CHECK (trip_tier IN ('SHORT_HOP', 'CROSS_TOWN', 'OUTER_BORO', 'AIRPORT_LONG', 'UNCLASSIFIED')),

    -- Paid Passenger Charges & "Where Every $100 Goes"
    charge_trips           BIGINT           NOT NULL DEFAULT 0 CHECK (charge_trips >= 0),
    pre_tip_cents          BIGINT           NOT NULL DEFAULT 0,
    fare_cents             BIGINT           NOT NULL DEFAULT 0,
    taxes_bcf_cents        BIGINT           NOT NULL DEFAULT 0,  -- HVFHV: sales_tax + bcf
    tolls_airport_cents    BIGINT           NOT NULL DEFAULT 0,  -- HVFHV: tolls + airport_fee

    -- Congestion Fees (NYS known denominator + CBD strictly Jan 5, 2025+)
    nys_known_trips        BIGINT           NOT NULL DEFAULT 0 CHECK (nys_known_trips >= 0),
    nys_pos_trips          BIGINT           NOT NULL DEFAULT 0 CHECK (nys_pos_trips >= 0),
    nys_pos_cents          BIGINT           NOT NULL DEFAULT 0,
    cbd_app_trips          BIGINT           NOT NULL DEFAULT 0 CHECK (cbd_app_trips >= 0),
    cbd_pos_trips          BIGINT           NOT NULL DEFAULT 0 CHECK (cbd_pos_trips >= 0),
    cbd_pos_cents          BIGINT           NOT NULL DEFAULT 0,

    -- Cost per Mile (independent valid distance subset within charge_ok)
    dist_pre_tip_cents     BIGINT           NOT NULL DEFAULT 0,
    valid_miles            DOUBLE PRECISION NOT NULL DEFAULT 0.0,

    -- Recorded Tipping (populated strictly on Taxi CARD & HVFHV IN_APP)
    pos_tip_trips          BIGINT           NOT NULL DEFAULT 0 CHECK (pos_tip_trips >= 0),
    tip_cents              BIGINT           NOT NULL DEFAULT 0,

    -- Independent HVFHV Driver Pay (driver_pay >= 0; matched rate denominators)
    pay_trips              BIGINT           NOT NULL DEFAULT 0 CHECK (pay_trips >= 0),
    pay_cents              BIGINT           NOT NULL DEFAULT 0,
    pay_rate_cents         BIGINT           NOT NULL DEFAULT 0,  -- pay where dist_ok & dur_ok
    pay_valid_miles        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    pay_valid_sec          BIGINT           NOT NULL DEFAULT 0,
    pay_fare_pay_cents     BIGINT           NOT NULL DEFAULT 0,  -- pay where fare_cents > 0
    pay_fare_base_cents    BIGINT           NOT NULL DEFAULT 0,

    PRIMARY KEY (month_start, service_code, pickup_borough, payment_group, trip_tier),
    CHECK (month_start = DATE_TRUNC('month', month_start)::DATE),
    CHECK (service_code <> 'FHV'),
    CHECK (charge_trips > 0 OR pay_trips > 0)
);

-- 2. $0.50 Price Bins (Re-aggregatable Medians & Q1-Q3 across any month/borough/tier)
CREATE TABLE IF NOT EXISTS gold.fact_financial_bins (
    month_start     DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code    VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    pickup_borough  VARCHAR(25) NOT NULL
        CHECK (pickup_borough IN ('Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island', 'Outside / Unmapped')),
    trip_tier       VARCHAR(15) NOT NULL
        CHECK (trip_tier IN ('SHORT_HOP', 'CROSS_TOWN', 'OUTER_BORO', 'AIRPORT_LONG', 'UNCLASSIFIED', 'ALL')),
    metric_type     VARCHAR(15) NOT NULL CHECK (metric_type IN ('PRE_TIP', 'POS_TIP', 'DRIVER_PAY')),
    bin_cents       INTEGER     NOT NULL CHECK (bin_cents >= 0 AND bin_cents % 50 = 0),
    trip_count      BIGINT      NOT NULL CHECK (trip_count > 0),
    PRIMARY KEY (month_start, service_code, pickup_borough, trip_tier, metric_type, bin_cents),
    CHECK (month_start = DATE_TRUNC('month', month_start)::DATE),
    CHECK (service_code <> 'FHV')
);

CREATE INDEX IF NOT EXISTS idx_fact_financial_bins_lookup
    ON gold.fact_financial_bins (metric_type, month_start, pickup_borough);

-- 3. Monthly 5-Way Coverage & Audit Gate (Reconciles 100% to Page 1 fact_market_daily)
CREATE TABLE IF NOT EXISTS gold.financial_coverage (
    source_month          CHAR(7)     NOT NULL,
    month_start           DATE        NOT NULL REFERENCES gold.dim_date(pickup_date),
    service_code          VARCHAR(10) NOT NULL REFERENCES gold.dim_service(service_code),
    silver_rows           BIGINT      NOT NULL CHECK (silver_rows >= 0),
    unsupported_rows      BIGINT      NOT NULL DEFAULT 0 CHECK (unsupported_rows >= 0),
    payment_excluded_rows BIGINT      NOT NULL DEFAULT 0 CHECK (payment_excluded_rows >= 0),
    missing_amount_rows   BIGINT      NOT NULL DEFAULT 0 CHECK (missing_amount_rows >= 0),
    invalid_amount_rows   BIGINT      NOT NULL DEFAULT 0 CHECK (invalid_amount_rows >= 0),
    charge_rows           BIGINT      NOT NULL DEFAULT 0 CHECK (charge_rows >= 0),
    pay_rows              BIGINT      NOT NULL DEFAULT 0 CHECK (pay_rows >= 0),
    zero_pay_rows         BIGINT      NOT NULL DEFAULT 0 CHECK (zero_pay_rows >= 0),
    neg_pay_rows          BIGINT      NOT NULL DEFAULT 0 CHECK (neg_pay_rows >= 0),
    receipt_gap_rows      BIGINT      NOT NULL DEFAULT 0 CHECK (receipt_gap_rows >= 0),
    pre_launch_cbd_rows   BIGINT      NOT NULL DEFAULT 0 CHECK (pre_launch_cbd_rows >= 0),
    pre_tip_sum_cents     BIGINT      NULL,
    status                VARCHAR(15) NOT NULL CHECK (status IN ('PENDING', 'BLOCKED', 'READY')),
    failure_reason        TEXT        NULL,
    processed_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_month, service_code),
    CHECK (month_start = DATE_TRUNC('month', month_start)::DATE),
    CHECK (
        status <> 'READY'
        OR silver_rows = unsupported_rows + payment_excluded_rows + missing_amount_rows + invalid_amount_rows + charge_rows
    )
);
