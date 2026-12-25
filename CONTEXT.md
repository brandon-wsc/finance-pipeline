# Domain Glossary

Canonical domain terms for `finance-pipeline`. Terms only — no implementation details.

- **Raw Revenue Snapshot**: An immutable verbatim capture of a TWSE or TPEx OpenAPI monthly revenue response, preserved with its first observation timestamp (`observed_at`), source origin, and timestamp precision because the upstream APIs serve only the latest period.
- **Canonical Monthly Revenue**: A normalized, exchange-unified Taiwan issuer monthly operating revenue record with Gregorian business period (`as_of_period`), integer NTD-thousands amounts, and Point-in-Time validity interval (`valid_period`).
- **Point-in-Time (PiT) Revision**: An immutable version of a company's monthly revenue for a given period, bounded by a half-open knowledge-time interval `[observed_at, superseded_at)` so restatements never overwrite historical queries.
- **Lunar New Year (LNY) Denoising**: Separating distorted standalone January and February single-month YoY readings from the clean January-plus-February combined reading emitted upon February's release, without retroactively mutating January signals.
- **TW-US Entity Link**: A curated mapping from a Taiwan issuer code to a US equity ticker, either a strict 1:1 ADR link or a polarity-tagged supply-chain, customer, equipment-vendor, or peer link.
- **Cross-Market Signal**: An immutable intelligence envelope derived from a canonical Taiwan monthly revenue revision for a mapped issuer, carrying look-ahead-safe timing (`published_at` and `as_of_period`) and structured metrics.
- **Signal US Link**: A many-to-many attribution record connecting a cross-market signal to a US ticker with mapping type, confidence, polarity-derived directional impact (`impact_direction`), relationship, and supporting numeric evidence.
- **Quarantined Row**: A malformed upstream OpenAPI row isolated during ingestion with its failure reason and raw payload so healthy rows proceed and parser fixes can reprocess and clear it later.
- **Tracked US Universe**: The active set of US equity tickers derived dynamically from `tw_us_entity_links`, classified into Taiwan ADRs (`tw_adr`) and US supply-chain leaders (`us_supply_chain`).
- **Effective US Trade Date**: The latest US equity trading date knowable at a given UTC timestamp under a 16:00 `America/New_York` market-close cutoff, preventing intraday look-ahead leakage of end-of-day closes.
- **US Daily Bar**: A split-adjusted end-of-day USD OHLCV price record for a tracked US equity, deduplicated by content hash so split revisions update cleanly while unchanged days no-op.
- **US Fundamentals Snapshot**: An append-only Point-in-Time valuation and financial-ratio snapshot in the issuer's Finnhub reporting currency (`USD`, `TWD`, `EUR`, etc.) for a tracked US equity, deduplicated by content hash so unchanged daily polls only refresh `last_seen_at`.
- **US SEC Filing**: A core periodic or current SEC filing metadata record (`10-K`, `10-Q`, `8-K`, `20-F`, `6-K`) keyed by accession number with UTC-normalized `accepted_at` for Point-in-Time queries.
