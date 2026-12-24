-- Unified canonical PostgreSQL schema for finance-pipeline (TWSE/TPEx Monthly Revenue -> US Signals).
-- Pure relational PostgreSQL 16+ (zero pgvector, zero signal_chunks, zero raw PDF storage).
-- Uses built-in PostgreSQL contrib extension btree_gist for non-overlapping Point-in-Time ranges.

CREATE EXTENSION IF NOT EXISTS btree_gist;

-- =============================================================================
-- 1. Immutable Raw Snapshot Archive
-- =============================================================================
-- TWSE (t187ap05_L) and TPEx (mopsfin_t187ap05_O) OpenAPI endpoints serve only
-- the latest reporting period with no historical query parameters. Every distinct
-- payload is retained here before parsing.

CREATE TABLE IF NOT EXISTS raw_revenue_snapshots (
    id BIGSERIAL PRIMARY KEY,
    market TEXT NOT NULL CHECK (market IN ('TWSE', 'TPEX')),
    source_origin TEXT NOT NULL CHECK (
        source_origin IN ('live_openapi', 'historical_backfill', 'manual_seed')
    ),
    source_url TEXT NOT NULL,
    -- Max parsed 出表日期 across rows; nullable so malformed snapshots remain inspectable.
    report_date_max DATE,
    -- Immutable first time this exact payload was observed; drives PiT semantics.
    observed_at TIMESTAMPTZ NOT NULL,
    observed_at_precision TEXT NOT NULL CHECK (
        observed_at_precision IN ('exact', 'date_only', 'estimated_filing_deadline')
    ),
    -- Operational heartbeat updated on identical payload re-fetch; never used in PiT queries.
    last_seen_at TIMESTAMPTZ NOT NULL,
    payload_sha256 TEXT NOT NULL CHECK (payload_sha256 ~ '^[0-9a-f]{64}$'),
    row_count INTEGER NOT NULL CHECK (row_count > 0),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_raw_snapshot_market_origin_sha UNIQUE (market, source_origin, payload_sha256),
    CONSTRAINT chk_raw_snapshot_payload_array CHECK (
        CASE
            WHEN jsonb_typeof(payload) = 'array' THEN jsonb_array_length(payload) = row_count
            ELSE FALSE
        END
    ),
    CONSTRAINT chk_raw_snapshot_last_seen CHECK (last_seen_at >= observed_at)
);

CREATE INDEX IF NOT EXISTS idx_raw_snapshot_market_observed
    ON raw_revenue_snapshots (market, observed_at DESC);


-- =============================================================================
-- 2. Unified SCD Type 2 Canonical Monthly Revenue Table
-- =============================================================================
-- Stores every TWSE and TPEx company-period revision with non-overlapping
-- half-open UTC validity intervals [observed_at, superseded_at).
-- Keying the exclusion constraint on (market, company_code, period_month) keeps
-- TWSE and TPEx writes disjoint; uplisting ties are resolved in v_tw_revenue_current.

CREATE TABLE IF NOT EXISTS tw_monthly_revenue (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id BIGINT NOT NULL REFERENCES raw_revenue_snapshots(id) ON DELETE RESTRICT,
    market TEXT NOT NULL CHECK (market IN ('TWSE', 'TPEX')),
    company_code TEXT NOT NULL CHECK (company_code ~ '^[0-9A-Z]{4,6}$'),
    company_name TEXT NOT NULL CHECK (length(company_name) > 0),
    industry TEXT,
    -- Canonical first-of-month Gregorian date (e.g. 2026-11-01 for ROC 11511).
    period_month DATE NOT NULL CHECK (EXTRACT(DAY FROM period_month) = 1),
    report_date DATE NOT NULL,
    source_origin TEXT NOT NULL CHECK (
        source_origin IN ('live_openapi', 'historical_backfill', 'manual_seed')
    ),
    observed_at_precision TEXT NOT NULL CHECK (
        observed_at_precision IN ('exact', 'date_only', 'estimated_filing_deadline')
    ),
    -- Half-open UTC validity range [observed_at, superseded_at); upper infinity = active revision.
    valid_period TSTZRANGE NOT NULL,
    -- Amounts in exact integer thousands of NTD (signed BIGINT allows sales reversals).
    revenue_k BIGINT,
    prior_month_revenue_k BIGINT,
    prior_year_revenue_k BIGINT,
    -- Wide NUMERIC(14, 4) accommodates small-cap/biotech percentage spikes without overflow.
    mom_pct NUMERIC(14, 4),
    yoy_pct NUMERIC(14, 4),
    ytd_revenue_k BIGINT,
    prior_year_ytd_revenue_k BIGINT,
    ytd_yoy_pct NUMERIC(14, 4),
    remarks TEXT,
    -- SHA-256 of canonical financial/identity/remarks fields EXCLUDING report_date
    -- so daily OpenAPI re-exports with unchanged figures are idempotent no-ops.
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_tw_rev_valid_period_bounds CHECK (
        NOT isempty(valid_period)
        AND NOT lower_inf(valid_period)
        AND lower_inc(valid_period)
        AND NOT upper_inc(valid_period)
    ),
    CONSTRAINT ex_tw_rev_no_overlap EXCLUDE USING gist (
        market WITH =,
        company_code WITH =,
        period_month WITH =,
        valid_period WITH &&
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_tw_rev_current
    ON tw_monthly_revenue (market, company_code, period_month)
    WHERE upper_inf(valid_period);

CREATE INDEX IF NOT EXISTS idx_tw_rev_period_current
    ON tw_monthly_revenue (period_month DESC, market, company_code)
    WHERE upper_inf(valid_period);

CREATE INDEX IF NOT EXISTS idx_tw_rev_snapshot
    ON tw_monthly_revenue (snapshot_id);


-- =============================================================================
-- 3. Unified TW-to-US Entity Mapping Table (ADRs + Supply Chain / Peers)
-- =============================================================================
-- Partial unique indexes enforce strict 1:1 cardinality for adr_1to1 links while
-- allowing N:M supply-chain and peer edges in the same table.

CREATE TABLE IF NOT EXISTS tw_us_entity_links (
    id BIGSERIAL PRIMARY KEY,
    tw_code TEXT NOT NULL CHECK (tw_code ~ '^[0-9A-Z]{4,6}$'),
    tw_name TEXT NOT NULL CHECK (length(tw_name) > 0),
    us_ticker TEXT NOT NULL CHECK (us_ticker ~ '^[A-Z0-9.\-]{1,10}$'),
    link_kind TEXT NOT NULL CHECK (
        link_kind IN ('adr_1to1', 'customer', 'supplier', 'equipment_vendor', 'direct_peer')
    ),
    polarity TEXT NOT NULL CHECK (
        polarity IN ('positive_readthrough', 'inverse_readthrough', 'mixed_readthrough')
    ),
    confidence DOUBLE PRECISION NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    relationship TEXT NOT NULL CHECK (length(relationship) > 0),
    adr_exchange TEXT,
    adr_ratio TEXT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_tw_us_entity_links_pair UNIQUE (tw_code, us_ticker),
    CONSTRAINT chk_entity_link_adr_shape CHECK (
        (
            link_kind = 'adr_1to1'
            AND adr_exchange IS NOT NULL
            AND adr_ratio IS NOT NULL
            AND polarity = 'positive_readthrough'
            AND confidence = 1.0
        )
        OR (
            link_kind <> 'adr_1to1'
            AND adr_exchange IS NULL
            AND adr_ratio IS NULL
        )
    )
);

-- Cover active ADR links only so a re-pointed 1:1 mapping can deactivate the old row.
DROP INDEX IF EXISTS uq_tw_us_entity_links_adr_tw;
DROP INDEX IF EXISTS uq_tw_us_entity_links_adr_us;

CREATE UNIQUE INDEX IF NOT EXISTS uq_tw_us_entity_links_active_adr_tw
    ON tw_us_entity_links (tw_code)
    WHERE link_kind = 'adr_1to1' AND active;

CREATE UNIQUE INDEX IF NOT EXISTS uq_tw_us_entity_links_active_adr_us
    ON tw_us_entity_links (us_ticker)
    WHERE link_kind = 'adr_1to1' AND active;

CREATE INDEX IF NOT EXISTS idx_tw_us_entity_links_tw_active
    ON tw_us_entity_links (tw_code)
    WHERE active;

CREATE INDEX IF NOT EXISTS idx_tw_us_entity_links_us_active
    ON tw_us_entity_links (us_ticker)
    WHERE active;


-- =============================================================================
-- 4. Cross-Market Signals & US Ticker Attribution Links
-- =============================================================================
-- Emitted for TW companies with active tw_us_entity_links.
-- Hard boundary: impact_direction lives ONLY on signal_us_links, never here.

CREATE TABLE IF NOT EXISTS cross_market_signals (
    id BIGSERIAL PRIMARY KEY,
    source_market TEXT NOT NULL CHECK (source_market = 'TW'),
    source_doc_id TEXT NOT NULL,
    revenue_row_id BIGINT NOT NULL REFERENCES tw_monthly_revenue(id) ON DELETE RESTRICT,
    report_type TEXT NOT NULL CHECK (
        report_type IN ('monthly_revenue', 'lny_combined_jan_feb')
    ),
    source_ticker TEXT NOT NULL CHECK (source_ticker ~ '^[0-9A-Z]{4,6}$'),
    source_name TEXT NOT NULL,
    title TEXT NOT NULL,
    source_url TEXT NOT NULL,
    -- Immutable copy of lower(tw_monthly_revenue.valid_period) for single-table PiT filtering.
    published_at TIMESTAMPTZ NOT NULL,
    as_of_period TEXT NOT NULL CHECK (as_of_period ~ '^[0-9]{4}-(0[1-9]|1[0-2])$'),
    english_summary TEXT NOT NULL,
    tags TEXT[] NOT NULL DEFAULT '{}',
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_cross_market_signals_market_doc UNIQUE (source_market, source_doc_id),
    CONSTRAINT uq_cross_market_signals_rev_kind UNIQUE (revenue_row_id, report_type),
    CONSTRAINT chk_lny_combined_only_feb CHECK (
        report_type <> 'lny_combined_jan_feb' OR right(as_of_period, 2) = '02'
    )
);

CREATE INDEX IF NOT EXISTS idx_cross_market_signals_market_published
    ON cross_market_signals (source_market, published_at DESC);

CREATE INDEX IF NOT EXISTS idx_cross_market_signals_pit_dedupe
    ON cross_market_signals (source_market, source_ticker, as_of_period, report_type, published_at DESC);

CREATE INDEX IF NOT EXISTS idx_cross_market_signals_tags_gin
    ON cross_market_signals USING gin (tags);

CREATE TABLE IF NOT EXISTS signal_us_links (
    id BIGSERIAL PRIMARY KEY,
    signal_id BIGINT NOT NULL REFERENCES cross_market_signals(id) ON DELETE CASCADE,
    entity_link_id BIGINT REFERENCES tw_us_entity_links(id) ON DELETE SET NULL,
    us_ticker TEXT NOT NULL CHECK (us_ticker ~ '^[A-Z0-9.\-]{1,10}$'),
    mapping_type TEXT NOT NULL CHECK (
        mapping_type IN ('adr_1to1', 'customer', 'supplier', 'equipment_vendor', 'direct_peer')
    ),
    confidence DOUBLE PRECISION NOT NULL CHECK (confidence >= 0.0 AND confidence <= 1.0),
    impact_direction TEXT NOT NULL CHECK (
        impact_direction IN ('positive', 'negative', 'neutral', 'mixed')
    ),
    relationship TEXT NOT NULL DEFAULT '',
    evidence_quote TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_signal_us_links_signal_ticker UNIQUE (signal_id, us_ticker)
);

CREATE INDEX IF NOT EXISTS idx_signal_us_links_us_ticker_signal
    ON signal_us_links (us_ticker, signal_id);


-- =============================================================================
-- 5. Per-Row Quarantine (Isolated Parse Failures)
-- =============================================================================
-- source_market stays consistent ('TW') across all tables; originating exchange
-- is recorded in `market`. Retains raw JSON row (Open Government Data License).

CREATE TABLE IF NOT EXISTS signal_quarantine (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id BIGINT REFERENCES raw_revenue_snapshots(id) ON DELETE SET NULL,
    source_market TEXT NOT NULL CHECK (source_market = 'TW'),
    market TEXT NOT NULL CHECK (market IN ('TWSE', 'TPEX')),
    source_doc_id TEXT NOT NULL,
    source_url TEXT NOT NULL,
    reason TEXT NOT NULL,
    raw_row JSONB NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_signal_quarantine_market_doc UNIQUE (source_market, source_doc_id)
);


-- =============================================================================
-- 6. Derived Point-in-Time & Current Views
-- =============================================================================
-- Derives revision_no, prior_revision_revenue_k, ISO period, and LNY flags
-- dynamically so future out-of-order backfills never rewrite live rows.

CREATE OR REPLACE VIEW v_tw_revenue_history AS
SELECT
    r.id,
    r.snapshot_id,
    r.market,
    r.company_code,
    r.company_name,
    r.industry,
    r.period_month,
    to_char(r.period_month, 'YYYY-MM') AS as_of_period,
    r.report_date,
    r.source_origin,
    r.observed_at_precision,
    r.valid_period,
    lower(r.valid_period) AS observed_at,
    CASE WHEN upper_inf(r.valid_period) THEN NULL ELSE upper(r.valid_period) END AS superseded_at,
    upper_inf(r.valid_period) AS is_current,
    ROW_NUMBER() OVER (
        PARTITION BY r.market, r.company_code, r.period_month
        ORDER BY lower(r.valid_period), r.id
    ) AS revision_no,
    LAG(r.revenue_k) OVER (
        PARTITION BY r.market, r.company_code, r.period_month
        ORDER BY lower(r.valid_period), r.id
    ) AS prior_revision_revenue_k,
    (EXTRACT(MONTH FROM r.period_month)::int IN (1, 2)) AS is_lny_window,
    (EXTRACT(MONTH FROM r.period_month)::int = 2) AS is_lny_clean_ytd,
    r.revenue_k,
    r.prior_month_revenue_k,
    r.prior_year_revenue_k,
    r.mom_pct,
    r.yoy_pct,
    r.ytd_revenue_k,
    r.prior_year_ytd_revenue_k,
    r.ytd_yoy_pct,
    r.remarks,
    r.content_sha256
FROM tw_monthly_revenue r;

-- Active snapshot per company-period; prefers TWSE over TPEX on uplisting ties.
CREATE OR REPLACE VIEW v_tw_revenue_current AS
SELECT DISTINCT ON (h.company_code, h.period_month)
    h.*
FROM v_tw_revenue_history h
WHERE h.is_current
ORDER BY h.company_code, h.period_month, (h.market = 'TWSE') DESC, h.observed_at DESC;
