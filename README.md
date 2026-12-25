# finance-pipeline

Prefect + PostgreSQL Point-in-Time ingestion pipeline for Taiwan monthly operating revenue from official **TWSE OpenAPI** (`t187ap05_L`) and **TPEx OpenAPI** (`mopsfin_t187ap05_O`), mapped to US tickers via curated ADR and supply-chain links (`tw_us_entity_links` → `cross_market_signals` + `signal_us_links`).

## Core Capabilities

- **Immutable Snapshot Archive**: Preserves every distinct TWSE/TPEx OpenAPI response (since upstream endpoints serve only the latest period) with schema support for optional future historical backfill (`source_origin`, `observed_at_precision`).
- **Canonical Schema & Point-in-Time (PiT) Versioning**: Normalizes ROC calendar dates (`YYYMM` / `YYYMMDD`) and NTD-thousands amounts into a single SCD Type 2 `tw_monthly_revenue` table backed by PostgreSQL `TSTZRANGE` + `EXCLUDE USING gist`.
- **Jan–Feb Lunar New Year Denoising**: Flags standalone Jan/Feb signals as `lny_distorted` (`impact_direction = 'neutral'`) and emits a separate clean `lny_combined_jan_feb` signal when Feb revenue is observed using native YTD figures—never mutating prior Jan signals.
- **Cross-Market US Mapping**: Deterministic, zero-LLM signal generation using a configurable YoY neutrality deadband (`±2.0%` default) and polarity-aware US ticker attribution (`signal_us_links`).

## CLI Commands

```bash
# Sync schema and TW-US entity links seed
uv run tw-seed-links

# Run daily TWSE + TPEx ingestion flow
uv run tw-revenue-flow

# Query look-ahead-safe US ticker signals (excludes LNY-distorted standalone months by default)
uv run tw-query --us-ticker NVDA --us-ticker TSM --as-of 2026-03-15 --json

# Run daily US market ingestion flow (Alpaca EOD bars + Finnhub fundamentals & SEC filings)
uv run us-market-flow --backfill-days 365
uv run us-market-flow
```

## Read-Only MCP Server (`finance-mcp`)

The optional `mcp` extra exposes 5 read-only, PostgreSQL-backed `stdio` tools (`list_tracked_universe`, `get_us_ticker_brief`, `get_revenue_event_reactions`, `get_us_price_history`, `query_cross_market_signals`) with zero live external API calls and session-level `default_transaction_read_only=on`.

```bash
uv sync --extra mcp
uv run finance-mcp
```

Example MCP client config (Antigravity / Claude Desktop):

```json
{
  "mcpServers": {
    "finance-pipeline": {
      "command": "uv",
      "args": ["--directory", "/path/to/finance-pipeline", "run", "--extra", "mcp", "finance-mcp"],
      "env": {
        "DATABASE_URL": "postgresql://finance:finance@localhost:5433/finance_pipeline"
      }
    }
  }
}
```

## Local Development & Tests

```bash
docker compose up -d
docker exec finance-pipeline-postgres createdb -U finance finance_pipeline_test
uv run ruff check .
uv run basedpyright
uv run pytest
TEST_DATABASE_URL=postgresql://finance:finance@localhost:5433/finance_pipeline_test uv run pytest -m integration
```

`uv run pytest` skips integration tests unless `TEST_DATABASE_URL` is set. Integration tests truncate pipeline tables in `TEST_DATABASE_URL`, so point it at a dedicated test database.

The schema replaces the KR-era tables and does not alter an existing database in place. Recreate any database created by an earlier version (or drop its legacy tables and extension) before running `tw-seed-links` or `tw-revenue-flow`.

## Docs

- Agent guide & hard boundaries: [AGENTS.md](AGENTS.md)
- Domain glossary: [CONTEXT.md](CONTEXT.md)
- Active ADRs: [docs/adr/](docs/adr/)
