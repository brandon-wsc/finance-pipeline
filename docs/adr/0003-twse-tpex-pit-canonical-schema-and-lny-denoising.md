# ADR-0003: TWSE/TPEx OpenAPI Point-in-Time Canonical Schema and LNY Denoising

- **Status:** Accepted
- **Date:** 2026-12-25

## Context

Previously, `finance-pipeline` scraped Korean broker research PDFs from Naver Finance and ran LLM extraction + `pgvector` RAG (`signal_chunks`). Broker research carries copyright/redistribution compliance risks, brittle PDF parsing, and ongoing LLM/embedding costs.

Taiwan's official exchange OpenAPI endpoints—TWSE (`t187ap05_L`, listed) and TPEx (`mopsfin_t187ap05_O`, OTC)—provide compliant, structured monthly operating revenue across the core semiconductor, AI server, and consumer hardware supply chains. However, these endpoints introduce three engineering challenges:
1. **No historical query parameters:** Both endpoints return only the latest reporting period snapshot and overwrite restatements in place.
2. **Daily re-exports:** `出表日期` (report generation date) advances daily even when company revenue figures have not changed.
3. **Lunar New Year (LNY) distortion:** Single-month January and February YoY figures swing wildly as LNY shifts between late January and mid-February.

## Decision

1. **Pure relational PostgreSQL (remove `pgvector`, `signal_chunks`, PDF/LLM deps):**
   - Drop `pgvector`, `signal_chunks`, `pymupdf`, `pdfplumber`, `beautifulsoup4`, and `openai`.
   - Use only built-in PostgreSQL contrib `btree_gist` (supported natively on Neon and standard Postgres 16).
2. **Immutable raw snapshots + SCD Type 2 `TSTZRANGE` canonical revenue:**
   - Persist every distinct OpenAPI payload in `raw_revenue_snapshots` keyed by `(market, source_origin, payload_sha256)` with immutable `observed_at` and operational `last_seen_at`, plus `source_origin` and `observed_at_precision` to accommodate optional future historical backfills cleanly.
   - Store unified TWSE/TPEx records in `tw_monthly_revenue` with half-open `valid_period TSTZRANGE` (`[observed_at, superseded_at)`) protected by `EXCLUDE USING gist (market WITH =, company_code WITH =, period_month WITH =, valid_period WITH &&)`.
   - Compute `content_sha256` over canonical financial/identity/remarks fields **excluding `report_date`** (`出表日期`) so unchanged daily re-exports are idempotent no-ops.
   - Derive `revision_no`, `prior_revision_revenue_k`, `as_of_period`, and LNY window flags dynamically in `v_tw_revenue_history` so out-of-order historical backfills never rewrite live rows.
3. **Look-ahead-safe Jan–Feb LNY denoising:**
   - Standalone Jan and Feb `monthly_revenue` signals are tagged `lny_distorted` and force `impact_direction = 'neutral'`; `SignalQuery.exclude_lny_distorted` defaults to `True`.
   - Upon observing February data, emit a separate `lny_combined_jan_feb` signal using the API's native YTD cumulative revenue (`累計營業收入`, which equals Jan+Feb combined in month 02) with `published_at` equal to February's `observed_at`. Prior January signals are never mutated.
4. **Unified `tw_us_entity_links` and deterministic `SignalPolicy`:**
   - Merge 1:1 ADRs and N:M supply-chain/peer links into `tw_us_entity_links`, enforcing strict 1:1 ADR cardinality via DB `CHECK` and partial unique indexes.
   - Map YoY changes through a configurable neutrality deadband (default `±2.0%`) and `(cue, polarity)` matrix to compute `signal_us_links.impact_direction`. Emit `cross_market_signals` only for mapped issuers while retaining 100% of TWSE/TPEx issuers in `tw_monthly_revenue` so `relink_signals()` can backfill attributions when mappings expand.

## Consequences

- **Positive:** 100% compliant open data; zero LLM/embedding cost; mathematically enforced non-overlapping PiT intervals; clean separation of LNY noise from actionable Jan+Feb combined signals; lightweight wheel install for Prefect Cloud.
- **Trade-offs:** Requires daily polling (especially days 1–12 of each month) to accumulate Point-in-Time history; starting live collection from today means historical YoY time-series depth builds over time unless an optional one-time backfill is ingested via `RevenuePipeline.ingest_archive`.
