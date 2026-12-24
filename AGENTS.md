# Agent brief — finance-pipeline

Short map for coding agents. Prefer these sources over inventing parallel docs or shapes. Do not copy these rules into `.cursor/rules` or `CLAUDE.md`.

## What this is

Prefect + PostgreSQL ingestion pipeline for Korean broker research reports (Naver Finance), mapping KR reports to US tickers via a static 1:1 ADR lookup table (`kr_us_adr_map`) and LLM-assisted supply-chain/peer extraction (`signal_us_links`).

## Single sources of truth

| Concern | Authority | Notes |
|---------|-----------|-------|
| Domain glossary | [`CONTEXT.md`](CONTEXT.md) | Terms only — no implementation |
| Active decisions (ADR) | [`docs/adr/`](docs/adr/) | Active decisions only (git keeps history); ADR changes (create/rewrite/delete) require human approval |
| Database schema | [`src/finance_pipeline/db/schema.sql`](src/finance_pipeline/db/schema.sql) | Postgres + `pgvector` DDL for `kr_us_adr_map`, `cross_market_signals`, `signal_us_links`, `signal_chunks`, `signal_quarantine` |
| Static ADR seed | [`data/seeds/kr_us_adr_map.json`](data/seeds/kr_us_adr_map.json) | 1:1 KRX-to-US ADR mappings |

## Hard boundaries

1. **No raw PDF redistribution** — Store metadata, English summary, tags, and source URL in PostgreSQL; never store or commit raw broker PDFs.
2. **Look-ahead safety** — Track both `published_at` (`TIMESTAMPTZ`) and `as_of_period` (`TEXT`) on `cross_market_signals`; keep `impact_direction` on `signal_us_links`, never on `cross_market_signals`.
3. **Deterministic idempotency** — Build `source_doc_id = f"kr_{report_type}_{nid}"`; upsert `cross_market_signals` on `(source_market, source_doc_id)` and `signal_us_links` on `(signal_id, us_ticker)`.
4. **No Finnhub Prefect pipeline** — Keep scope single-source (`KR` only) with static ADR lookup + LLM-assisted mapping.

## Branching & PRs

- Integration branch: `main` (on-demand `release/vX.Y`; hotfixes cherry-picked back to `main`).
- Squash merge PRs; ASCII-only Conventional Commit PR titles (`type(scope): summary`, <=72 chars).
- Run `/bstack-open-pr` (includes `/bstack-code-review` diff-bound stamp). Never auto-merge.
- Dependabot PRs (`dependabot[bot]`) are exempt from the branch/title conventions and the review-receipt gate; all other CI checks still gate manual squash merge.

## Quick commands

```bash
uv run ruff check .
uv run basedpyright
uv run pytest
```
