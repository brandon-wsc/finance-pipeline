# Signal Query & Read-Only MCP

Cross-market query surfaces (`tw-query` CLI and `finance-mcp` stdio server) expose look-ahead-safe Taiwan monthly revenue signals, US equity price history, event-study reactions, and ticker dossiers backed strictly by read-only PostgreSQL transactions (`default_transaction_read_only=on`).

## Sub-features

- `cli-query-pit` filters signals by `--us-ticker`, `--tw-code`, and `--as-of` without leaking signals published after the cutoff.
- `mcp-signals` screens cross-market signals via `query_cross_market_signals` with `exclude_lny_distorted` defaulting to `true`.
- `mcp-brief` returns a structured cross-market dossier via `get_us_ticker_brief` (USD returns, fundamentals, SEC filings, ADR revenue, and TW supply-chain signals).
- `mcp-reactions` computes deterministic `T0`/`T+1`/`T+5`/`T+20` US equity price reactions via `get_revenue_event_reactions`.
- `mcp-readonly` executes every `finance-mcp` tool with zero external API calls and rejects any untracked ticker cleanly.

## How to get to it (user POV)

- Run `uv run tw-query --us-ticker <TICKER> --as-of <YYYY-MM-DD> --json` in a terminal.
- Connect an MCP client to `uv run finance-mcp` over `stdio` and invoke `query_cross_market_signals`, `get_us_ticker_brief`, `get_us_price_history`, or `get_revenue_event_reactions`.

## Driving it with verify-finance-pipeline

Preconditions:

- Isolated Postgres 16 is launched (`harness.sh launch --run-id "$RUN_ID"`), `state.env` is sourced, and `harness.sh doctor --run-id "$RUN_ID"` reports `"status": "ok"`.
- For non-empty signal/brief/reaction payloads, run the [TW Monthly Revenue Ingestion](./tw-revenue-ingestion.md) and [US Market Ingestion](./us-market-ingestion.md) recipes first in the same `$RUN_ID`.

- **Query signals via CLI with look-ahead cutoff.** Run `uv run tw-query --us-ticker TSM --as-of 2020-01-01 --json | tee "$EVIDENCE_DIR/tw-query-past-cutoff.json"`. Exit code `0` and output is `[]` (proving no future signals leak before `as_of`).
- **Query signals via MCP.** Run `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call query_cross_market_signals --args '{"us_tickers":["TSM"],"limit":5}' --out "$EVIDENCE_DIR/mcp-signals-tsm.json"`. Exit code `0` and `"is_error": false`.
- **Fetch US ticker brief via MCP.** Run `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call get_us_ticker_brief --args '{"us_ticker":"TSM","include_bars":true,"bar_days":10}' --out "$EVIDENCE_DIR/mcp-brief-tsm.json"`. Exit code `0`, `"is_error": false`, and `result.us_ticker == "TSM"`.
- **Fetch event reactions via MCP.** Run `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call get_revenue_event_reactions --args '{"us_ticker":"TSM","limit":5}' --out "$EVIDENCE_DIR/mcp-reactions-tsm.json"`. Exit code `0` and `"is_error": false`.

## Gotchas

- `finance-mcp` opens PostgreSQL connections with `default_transaction_read_only=on`; any accidental write in a service query will raise a Postgres read-only transaction error.
- `tw-query` treats a `YYYY-MM-DD` `--as-of` argument as `YYYY-MM-DDT23:59:59+00:00` UTC. Pass a full ISO-8601 timestamp with timezone when testing intraday PiT cutoffs.
- `get_revenue_event_reactions` requires both `cross_market_signals` and `us_daily_bars` covering `T0`..`T+20` to populate non-null return windows; if only a seed-only DB is present, it returns an empty event list rather than an error.
