# Agent brief — finance-pipeline

Short map for coding agents. Prefer these sources over inventing parallel docs or shapes. Do not copy these rules into `.cursor/rules` or `CLAUDE.md`.

## What this is

Prefect + PostgreSQL Point-in-Time ingestion pipeline for Taiwan monthly operating revenue from official **TWSE OpenAPI** (`t187ap05_L`) and **TPEx OpenAPI** (`mopsfin_t187ap05_O`) plus daily US market data (**Alpaca Market Data API** EOD bars and **Finnhub API** reporting-currency fundamentals & SEC filings) for the dynamically tracked `tw_us_entity_links` universe, exposed downstream via a strictly read-only `stdio` MCP server (`finance-mcp` in `src/finance_pipeline/mcp/`).

## Single sources of truth

| Concern | Authority | Notes |
|---------|-----------|-------|
| Domain glossary | [`CONTEXT.md`](CONTEXT.md) | Terms only — no implementation |
| Active decisions (ADR) | [`docs/adr/`](docs/adr/) | Active decisions only (git keeps history); ADR changes (create/rewrite/delete) require human approval |
| Database schema | [`src/finance_pipeline/db/schema.sql`](src/finance_pipeline/db/schema.sql) | Pure relational Postgres + `btree_gist` DDL (no `pgvector`) for TW tables (`raw_revenue_snapshots`, `tw_monthly_revenue`, `tw_us_entity_links`, `cross_market_signals`, `signal_us_links`, `signal_quarantine`), US tables (`us_daily_bars`, `us_fundamentals_snapshots`, `us_sec_filings`), and PiT/universe views (`v_tw_revenue_history`, `v_tw_revenue_current`, `v_us_tracked_universe`) |
| TW-US entity links seed | [`data/seeds/tw_us_entity_links.json`](data/seeds/tw_us_entity_links.json) | Unified 1:1 TW-to-US ADRs and N:M supply-chain/peer mappings |
| Verification harness | [`.agents/skills/verify-finance-pipeline/SKILL.md`](.agents/skills/verify-finance-pipeline/SKILL.md) | Isolated Postgres 16 launch, doctor, CLI/MCP recipes, and cleanup |

## Hard boundaries

1. **Compliant open & authorized API data only** — Ingest only compliant TWSE/TPEx OpenAPI data (Taiwan Open Government Data License) and authorized US market APIs (Alpaca Market Data, Finnhub) for active `tw_us_entity_links` tickers; never scrape copyrighted broker PDFs or commit raw broker research.
2. **Look-ahead safety & Point-in-Time versioning** — Separate `observed_at`/`published_at` (`TIMESTAMPTZ`) from `as_of_period` (`YYYY-MM`); enforce non-overlapping `valid_period` ranges in Postgres; keep `impact_direction` strictly on `signal_us_links`, never on `cross_market_signals`.
3. **Lunar New Year denoising without retroactive mutation** — Flag standalone Jan/Feb signals as `lny_distorted` with `impact_direction = 'neutral'`, and emit a separate `lny_combined_jan_feb` signal on Feb observation using native YTD figures without mutating prior Jan signals.
4. **Deterministic idempotency** — Deduplicate raw snapshots on `(market, source_origin, payload_sha256)`, exclude `report_date` from `content_sha256` so daily re-exports no-op, and upsert `cross_market_signals` on `(source_market, source_doc_id)` and `signal_us_links` on `(signal_id, us_ticker)`.
5. **Pure relational stack** — No `pgvector`, no `signal_chunks`, no PDF parsers, and no LLM dependencies.

## Branching & PRs

- Integration branch: `main` (on-demand `release/vX.Y`; hotfixes cherry-picked back to `main`).
- Squash merge PRs; ASCII-only Conventional Commit PR titles (`type(scope): summary`, <=72 chars).
- Run `/bstack-open-pr` (includes `/bstack-code-review` diff-bound stamp). Never auto-merge.
- Dependabot PRs (`dependabot[bot]`) are exempt from the branch/title conventions and the review-receipt gate; all other CI checks still gate manual squash merge.

## Quick commands

```bash
uv run ruff check .
uv run basedpyright
uv run pytest --cov=finance_pipeline --cov-report=json:coverage.json
python3 scripts/check-coverage-tiers.py coverage.json
python3 scripts/check-boundaries.py
python3 scripts/check-swallowed-errors.py
```
