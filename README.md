# finance-pipeline

[![CI](https://github.com/brandon-wsc/finance-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/brandon-wsc/finance-pipeline/actions/workflows/ci.yml)
![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

Point-in-Time (PiT) data pipeline built on **Prefect 3** and **PostgreSQL 16** that ingests official Taiwan monthly operating revenue from **TWSE OpenAPI** (`t187ap05_L`) and **TPEx OpenAPI** (`mopsfin_t187ap05_O`), pairs it with daily US market data (**Alpaca Market Data** EOD bars and **Finnhub** fundamentals & SEC filings), and serves look-ahead-safe cross-market signals via CLI and a strictly read-only `stdio` MCP server (`finance-mcp`).

Taiwan-listed companies are legally required to publish monthly operating revenue by the 10th of each month. `finance-pipeline` turns those monthly releases into deterministic, revision-safe signals mapped across 33 curated Taiwan-to-US links (20 Taiwan issuers → 18 US ADRs and semiconductor/AI supply-chain leaders including `TSM`, `NVDA`, `AAPL`, `AMD`, `ASML`, and `AVGO`).

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        TW["TWSE / TPEx OpenAPI<br/>(Monthly Revenue)"]
        ALP["Alpaca Market Data<br/>(SIP Split-Adjusted EOD)"]
        FIN["Finnhub API<br/>(Fundamentals & SEC Filings)"]
    end

    subgraph Flows["Prefect 3 Flows"]
        TWF["tw-revenue-flow"]
        USF["us-market-flow"]
    end

    subgraph Storage["PostgreSQL 16 + btree_gist"]
        PIT["PiT Revenue & Signals<br/>(SCD Type 2 TSTZRANGE)"]
        USDB["US Bars, Fundamentals & Filings<br/>(v_us_tracked_universe)"]
    end

    subgraph Consumers
        CLI["tw-query CLI"]
        MCP["finance-mcp<br/>(Read-Only stdio MCP)"]
    end

    TW --> TWF --> PIT
    PIT -.->|"active US universe"| USF
    ALP --> USF --> USDB
    FIN --> USF
    PIT --> CLI
    PIT --> MCP
    USDB --> MCP
```

## Core Capabilities

- **Immutable Snapshot Archive**: Preserves every distinct TWSE/TPEx OpenAPI response (since upstream endpoints serve only the latest period) with `source_origin` and `observed_at_precision` metadata for optional historical backfill.
- **Canonical Schema & Point-in-Time Versioning**: Normalizes ROC calendar dates (`YYYMM` / `YYYMMDD`) and NTD-thousands amounts into an SCD Type 2 `tw_monthly_revenue` table backed by PostgreSQL `TSTZRANGE` + `EXCLUDE USING gist`.
- **Jan–Feb Lunar New Year Denoising**: Flags standalone Jan/Feb signals as `lny_distorted` (`impact_direction = 'neutral'`) and emits a separate `lny_combined_jan_feb` signal when Feb revenue is observed using native YTD figures—never mutating prior Jan signals.
- **Cross-Market US Mapping**: Deterministic, zero-LLM signal generation using a configurable YoY neutrality deadband (`±2.0%` default) and polarity-aware US ticker attribution (`signal_us_links`).
- **Daily US Market Ingestion**: Tracks the active US universe from `tw_us_entity_links`, ingesting split-adjusted SIP EOD bars from Alpaca and reporting-currency fundamentals plus core SEC filings (`10-K`, `10-Q`, `8-K`, `20-F`, `6-K`) from Finnhub under a 16:00 `America/New_York` cutoff to prevent intraday look-ahead leakage.
- **Read-Only MCP Server**: Exposes PostgreSQL-backed cross-market query tools over `stdio` with zero live external API calls and session-level `default_transaction_read_only=on`.

## Quickstart

```bash
cp .env.example .env
docker compose up -d
uv sync --extra mcp

# 1. Initialize schema and seed the 33 TW-US entity links
uv run tw-seed-links

# 2. Run daily TWSE + TPEx ingestion flow
uv run tw-revenue-flow

# 3. Query look-ahead-safe US ticker signals (excludes LNY-distorted standalone months by default)
uv run tw-query --us-ticker NVDA --us-ticker TSM --as-of 2026-03-15 --json

# 4. Run daily US market ingestion flow (requires ALPACA_API_KEY, ALPACA_API_SECRET, FINNHUB_API_KEY)
uv run us-market-flow --backfill-days 365
uv run us-market-flow
```

## Read-Only MCP Server (`finance-mcp`)

Install the optional `mcp` extra and run the `stdio` server:

```bash
uv sync --extra mcp
uv run finance-mcp
```

| Tool | Purpose |
|------|---------|
| `list_tracked_universe` | List tracked Taiwan ADRs (`tw_adr`) and US supply-chain leaders (`us_supply_chain`) with freshness metadata. |
| `get_us_ticker_brief` | Cross-market dossier: USD returns, Finnhub fundamentals, SEC filings, ADR monthly revenue, and Taiwan supply-chain signals. |
| `get_revenue_event_reactions` | Deterministic `T0` / `T+1` / `T+5` / `T+20` US equity price reactions and `T+5` hit rate around Taiwan revenue releases. |
| `get_us_price_history` | Chronological USD EOD OHLCV bars with period return and high/low summary. |
| `query_cross_market_signals` | Screen look-ahead-safe signals by US ticker, TW code, period, confidence, and impact direction. |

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

## Deployment (Prefect Cloud)

Pushing a `release/vX.Y` branch triggers `.github/workflows/deploy.yml`. The workflow runs `.github/workflows/ci.yml` via `workflow_call` and deploys `tw-revenue-daily` and `us-market-daily` to Prefect Cloud with `git_clone` pinned to that release branch (`PREFECT_DEPLOY_BRANCH`).

Configure these secrets before the first release push:

- **GitHub `production` environment secrets**: `PREFECT_API_KEY`, `PREFECT_API_URL`
- **Prefect Cloud Secret Blocks**: `neon-database-url`, `alpaca-api-key`, `alpaca-api-secret`, `finnhub-api-key`

To deploy manually from a local checkout, pass the target release branch explicitly:

```bash
PREFECT_DEPLOY_BRANCH=release/v0.2 uv run prefect deploy --no-prompt --all
```

On a fresh database, trigger `tw-revenue-daily` first to initialize the schema and `tw_us_entity_links`, then run `us-market-daily`.

## Docs & License

- Agent guide & hard boundaries: [AGENTS.md](AGENTS.md)
- Domain glossary: [CONTEXT.md](CONTEXT.md)
- Active ADRs: [docs/adr/](docs/adr/)
- License: [MIT](LICENSE)
