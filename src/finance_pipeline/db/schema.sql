-- PostgreSQL schema for finance-pipeline (KR Broker Research -> US Mapping MVP)

CREATE TABLE IF NOT EXISTS kr_us_adr_map (
    krx_code TEXT PRIMARY KEY,
    kr_name TEXT NOT NULL,
    us_ticker TEXT NOT NULL UNIQUE,
    exchange TEXT NOT NULL,
    adr_ratio TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS cross_market_signals (
    id BIGSERIAL PRIMARY KEY,
    source_market TEXT NOT NULL,
    source_doc_id TEXT NOT NULL,
    report_type TEXT NOT NULL CHECK (report_type IN ('company', 'industry')),
    source_ticker TEXT,
    source_name TEXT,
    title TEXT NOT NULL,
    broker TEXT,
    source_url TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    as_of_period TEXT,
    english_summary TEXT NOT NULL,
    tags TEXT[] NOT NULL DEFAULT '{}',
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_cross_market_signals_market_doc UNIQUE (source_market, source_doc_id)
);

CREATE INDEX IF NOT EXISTS idx_cross_market_signals_market_published
    ON cross_market_signals (source_market, published_at DESC);

CREATE INDEX IF NOT EXISTS idx_cross_market_signals_market_ticker
    ON cross_market_signals (source_market, source_ticker);

CREATE TABLE IF NOT EXISTS signal_us_links (
    id BIGSERIAL PRIMARY KEY,
    signal_id BIGINT NOT NULL REFERENCES cross_market_signals(id) ON DELETE CASCADE,
    us_ticker TEXT NOT NULL,
    us_company_id TEXT,
    mapping_type TEXT NOT NULL CHECK (
        mapping_type IN (
            'adr_1to1',
            'explicit',
            'codename_inferred',
            'supply_chain_prior',
            'sector_readthrough'
        )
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

CREATE INDEX IF NOT EXISTS idx_signal_us_links_us_ticker
    ON signal_us_links (us_ticker);
