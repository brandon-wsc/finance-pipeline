# finance-pipeline

Prefect + PostgreSQL ingestion pipeline for Korean broker research reports (Naver Finance), mapping KR reports to US tickers via a static 1:1 ADR lookup table (`kr_us_adr_map`) and LLM-assisted supply-chain/peer extraction (`signal_us_links`).

## Scope & Boundaries

- **Single source (`KR` only)**: Naver Finance company & industry broker reports; no scheduled Finnhub pipeline.
- **Compliance**: Stores metadata, English summary, tags, and source URLs in PostgreSQL; raw broker PDFs are never committed or redistributed.
- **Look-ahead safety**: Tracks both `published_at` (`TIMESTAMPTZ`) and `as_of_period` (`TEXT`) on `cross_market_signals`; keeps `impact_direction` scoped per US ticker on `signal_us_links`.
- **Idempotency**: Deterministic `source_doc_id = f"kr_{report_type}_{nid}"` with upserts on `(source_market, source_doc_id)` and `(signal_id, us_ticker)`.

## Querying

```bash
uv run kr-query "HBM3E supply risk" --us-ticker NVDA --as-of 2026-12-24 --top-k 5
```

Add `--json` for machine-readable output.

## Local development / tests

```bash
docker compose up -d
docker exec finance-pipeline-postgres createdb -U finance finance_pipeline_test
uv run pytest
TEST_DATABASE_URL=postgresql://finance:finance@localhost:5433/finance_pipeline_test uv run pytest -m integration
```

`uv run pytest` skips integration tests unless `TEST_DATABASE_URL` is set. Integration tests truncate every pipeline table in the database named by `TEST_DATABASE_URL`, so point it at a dedicated database.

## Docs

- Agent guide & hard boundaries: [AGENTS.md](AGENTS.md)
- Domain glossary: [CONTEXT.md](CONTEXT.md)
- Active ADRs: [docs/adr/](docs/adr/)
