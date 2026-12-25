# ADR-0004: US Market Ingestion Pipeline and Read-Only Postgres MCP Server

- **Status:** Accepted
- **Date:** 2026-12-25

## Context

With TWSE/TPEx monthly operating revenue and curated `tw_us_entity_links` in PostgreSQL (ADR-0003), downstream AI agents and analysts need US equity price history, valuation metrics, and SEC filing metadata aligned Point-in-Time (PiT) with Taiwan revenue releases. Calling external market APIs live inside agent tool invocations would introduce latency, rate-limit failures, and look-ahead bias, while duplicating ticker lists across Python or Prefect config would drift from `tw_us_entity_links`.

## Decision

1. **Dynamic universe derivation and disjoint write ownership:**
   - Derive the tracked US equity universe dynamically from active `tw_us_entity_links` rows via `v_us_tracked_universe`, classifying tickers with an active `adr_1to1` link as `tw_adr` and all others as `us_supply_chain`.
   - Keep write ownership disjoint: `SignalStore` (`tw-revenue-daily`) owns TW tables and `tw_us_entity_links`; `UsMarketStore` (`us-market-daily`) reads `v_us_tracked_universe` and is the sole writer of `us_daily_bars`, `us_fundamentals_snapshots`, and `us_sec_filings`.
2. **US EOD bars PiT cutoff (`16:00 America/New_York`) and consolidated `sip` feed:**
   - Ingest split-adjusted daily EOD bars from Alpaca Market Data API (consolidated `sip` feed by default; the free Basic plan serves SIP history older than 15 minutes, so every request sets `end = observed_at - 16 minutes`) into `us_daily_bars`, upserting on `(us_ticker, trade_date)` gated by `content_sha256` so unchanged bars no-op while split-adjusted revisions update cleanly.
   - Enforce look-ahead safety in `effective_us_trade_date(as_of)`: convert `as_of` to `America/New_York` (DST-aware via `zoneinfo`); timestamps before `16:00 ET` may only read `trade_date <= date - 1 day`, and timestamps at/after `16:00 ET` may read `trade_date <= date`.
   - Record the feed on every bar; if `ALPACA_FEED=iex` is configured, surface its IEX-only volume explicitly (`feed = 'iex'` and `"us_bar_volume_is_iex_only"` in MCP `meta.warnings`).
3. **Finnhub fundamentals and SEC filings PiT semantics:**
   - Authenticate Finnhub strictly via the `X-Finnhub-Token` header (never query parameters) and pace requests at `>= 1.05s` (`FINNHUB_MIN_INTERVAL_SECONDS`) to stay within free-tier rate limits.
   - Fetch each ticker's authoritative ISO 4217 reporting `currency` from `/stock/profile2` (Finnhub maps foreign ADRs such as `TSM` and `UMC` to their home-market listing and reports `marketCapitalization`, `epsTTM`, `52WeekHigh`, and `52WeekLow` in that reporting currency, e.g. `TWD` or `EUR`, rather than `USD`) and fail loudly if `currency` is missing or invalid.
   - Store `/stock/metric?metric=all` as append-only snapshots in `us_fundamentals_snapshots` with currency-agnostic monetary columns (`market_cap_m`, `eps_ttm`, `week52_high`, `week52_low`) tagged by `currency` and deduplicated on `(us_ticker, content_sha256)` (including `currency` in the hash; unchanged polls only advance `last_seen_at`); PiT reads filter on `observed_at <= as_of`.
   - Store core SEC forms (`10-K`, `10-Q`, `8-K`, `20-F`, `6-K`) from `/stock/filings` in `us_sec_filings` keyed by `(us_ticker, access_number)`, normalizing Finnhub's US Eastern `acceptedDate` to UTC `accepted_at TIMESTAMPTZ`; PiT reads filter on `accepted_at <= as_of`.
4. **US market holidays as idempotent no-ops:**
   - Schedule `us-market-daily` on `0 22 * * 1-5` UTC without a third-party holiday calendar dependency. Running on ~9 US market holidays per year is a safe, content-hashed no-op buffered by `US_INCREMENTAL_OVERLAP_DAYS=5`.
5. **Explicit currency separation:**
   - Never silently convert or mix currencies. Store and expose US daily bars in `USD`, Finnhub fundamentals monetary fields in the issuer's reporting `currency` (declared on `fundamentals.currency` and `meta.currencies.us_fundamentals`, with `"us_fundamentals_non_usd_reporting_currency"` in `meta.warnings` when non-USD), and Taiwan revenue in integer `TWD_thousands`. Suppress `drawdown_from_52w_high_pct` when `fundamentals.currency != "USD"` so USD bar closes are never compared against non-USD 52-week highs.
6. **Strictly read-only Postgres `stdio` MCP server (`finance-mcp`):**
   - Isolate `mcp>=2.0.0` under `[project.optional-dependencies] mcp` (never `[project.dependencies]`) so Prefect daily ingestion flows (`pip_packages: ["."]`) never install the MCP SDK, and keep `src/finance_pipeline/mcp/__init__.py` free of eager SDK imports.
   - Enforce read-only access at both the Python guard layer (`PermissionError`) and the PostgreSQL session layer (`options="-c default_transaction_read_only=on"` on both `SignalStore(read_only=True)` and `UsMarketStore(read_only=True)`).
   - Expose 5 coarse-grained, zero-external-API tools (`list_tracked_universe`, `get_us_ticker_brief`, `get_revenue_event_reactions`, `get_us_price_history`, `query_cross_market_signals`) with date-only `as_of` UTC shorthand, `as_of`-scoped freshness metadata, and self-correcting `McpErrorPayload(error_code="TICKER_NOT_TRACKED", tracked_universe=[...])` responses.

## Consequences

- **Positive:** Deterministic, low-latency cross-market queries and `T0/T+1/T+5/T+20` event-reaction studies with zero live API calls during agent sessions; strict database-enforced read-only isolation; lightweight Prefect Cloud installs.
- **Trade-offs:** SIP bars on the free plan are unavailable for the most recent 15 minutes, and a manual run during US market hours may store a partial bar for the in-progress session, which the next run's overlap window corrects; daily US runs execute a ~57s no-op on US market holidays (3 Finnhub calls/ticker with 1.05s pacing); no automatic FX conversion between `USD`, non-USD Finnhub reporting currencies (`TWD`, `EUR`, etc.), and `TWD_thousands`.
