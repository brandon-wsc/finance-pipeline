# finance-pipeline verification map

This directory is the maintained source for verifying the user-facing behavior of `finance-pipeline`. Read this index before driving the app, then follow the matching feature file as the recipe.

## Baseline preconditions

- Launch an isolated Postgres 16 container with `.agents/skills/verify-finance-pipeline/scripts/harness.sh launch --run-id "$RUN_ID"` and `source "/tmp/finance-pipeline-verify-${RUN_ID}/state.env"`.
- Confirm `DATABASE_URL` points to `127.0.0.1:<ephemeral_port>` (never port `5433` or a production Neon URL).
- Confirm `PREFECT_HOME` points to `/tmp/finance-pipeline-verify-${RUN_ID}/prefect`.
- Run `.agents/skills/verify-finance-pipeline/scripts/harness.sh doctor --run-id "$RUN_ID"` and require `"status": "ok"` with all 5 MCP tools and all 33 active seeded entity links.
- Never drive a Postgres container that was not started by this verification run.

## Driving conventions

- Start every recipe from the baseline state unless its preconditions say otherwise.
- Treat every CLI command and MCP tool name as literal. Keep flags and JSON keys unchanged.
- Run CLI entrypoints through `uv run <command>` with `state.env` sourced.
- Run MCP calls through `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py`.
- Tear down with `harness.sh cleanup --run-id "$RUN_ID"` after every run (including failed runs). Never remove `$EVIDENCE_DIR` during cleanup.

## Proof and skip reporting

- Capture the user action (exact command, arguments, stdout, stderr, exit code) and the resulting state.
- Mutation proofs (seed sync, TW ingestion, US ingestion) require a read-only second view (`tw-query`, `finance-mcp`, or a read-only SQL query against `DATABASE_URL`).
- Save all proof artifacts under `$EVIDENCE_DIR` (`/tmp/finance-pipeline-verify-evidence/${RUN_ID}/`) and record the feature ID and entry point used.
- Report an unreachable path (for example, missing `ALPACA_API_KEY` or offline network) with the attempted command and the unmet precondition.
- Do not report a skipped entry point or fixture-backed run as live-API verified.

## Feature entry contract

Each feature file starts with an H1 title and one paragraph describing the user-visible behavior. It then uses four H2 sections in this order:

1. `Sub-features` lists short IDs with one line for each behavior.
2. `How to get to it (user POV)` lists every user entry point.
3. `Driving it with verify-finance-pipeline` starts with `Preconditions:` and uses labeled bullets pairing each user action with an exact command and observable result.
4. `Gotchas` lists traps that can waste or invalidate a verification run.

## Features

- [Seed & Tracked Universe](./seed-and-universe.md) covers `tw-seed-links` schema + seed sync, idempotency, and `finance-mcp` `list_tracked_universe` group filtering.
- [TW Monthly Revenue Ingestion](./tw-revenue-ingestion.md) covers `tw-revenue-flow`, snapshot deduplication, `--force-reprocess`, and LNY denoising invariants.
- [US Market Ingestion](./us-market-ingestion.md) covers `us-market-flow` for Alpaca EOD bars and Finnhub fundamentals/SEC filings across active tracked tickers.
- [Signal Query & Read-Only MCP](./signal-query-and-mcp.md) covers `tw-query` look-ahead filtering and `finance-mcp` cross-market read-only tools (`query_cross_market_signals`, `get_us_ticker_brief`, `get_us_price_history`, `get_revenue_event_reactions`).
