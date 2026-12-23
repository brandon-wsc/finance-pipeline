# finance-pipeline

Prefect + PostgreSQL ingestion pipeline for Korean broker research reports (Naver Finance), mapping KR reports to US tickers via a static 1:1 ADR lookup table (`kr_us_adr_map`) and LLM-assisted supply-chain/peer extraction (`signal_us_links`).

## Scope & Boundaries

- **Single source (`KR` only)**: Naver Finance company & industry broker reports; no scheduled Finnhub pipeline.
- **Compliance**: Stores metadata, English summary, tags, and source URLs in PostgreSQL; raw broker PDFs are never committed or redistributed.
- **Look-ahead safety**: Tracks both `published_at` (`TIMESTAMPTZ`) and `as_of_period` (`TEXT`) on `cross_market_signals`; keeps `impact_direction` scoped per US ticker on `signal_us_links`.
- **Idempotency**: Deterministic `source_doc_id = f"kr_{report_type}_{nid}"` with upserts on `(source_market, source_doc_id)` and `(signal_id, us_ticker)`.

## Docs

- Agent guide & hard boundaries: [AGENTS.md](AGENTS.md)
- Domain glossary: [CONTEXT.md](CONTEXT.md)
- Active ADRs: [docs/adr/](docs/adr/)
