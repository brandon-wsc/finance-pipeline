# US Market Ingestion

US market ingestion fetches Alpaca EOD split-adjusted daily bars and Finnhub reporting-currency fundamentals and SEC filings via Prefect for the active `tw_us_entity_links` universe (or a validated `--ticker` subset).

## Sub-features

- `us-ingest-subset` ingests EOD bars, fundamentals snapshots, and SEC filings for a targeted active ticker (`--ticker TSM --backfill-days 30`).
- `us-ingest-universe-guard` rejects a `--ticker` not present in active `tw_us_entity_links` without writing partial rows.
- `us-ingest-idempotent` re-running `us-market-flow` for the same ticker upserts bars and filings cleanly without duplicating snapshots when content hashes match.

## How to get to it (user POV)

- Run `uv run us-market-flow` for the full active universe.
- Run `uv run us-market-flow --ticker <TICKER> --backfill-days <N>` for a targeted subset and lookback window.

## Driving it with verify-finance-pipeline

Preconditions:

- Isolated Postgres 16 is launched (`harness.sh launch --run-id "$RUN_ID"`), `state.env` is sourced, and `harness.sh doctor --run-id "$RUN_ID"` reports `"status": "ok"`.
- Either valid `ALPACA_API_KEY`, `ALPACA_API_SECRET`, and `FINNHUB_API_KEY` with outbound HTTPS access are set, OR `ALPACA_DATA_URL` and `FINNHUB_BASE_URL` point at a local HTTP fixture server with non-empty dummy keys.

- **Run targeted US ingestion.** Run `uv run us-market-flow --ticker TSM --backfill-days 30 | tee "$EVIDENCE_DIR/us-flow-tsm.json"`. Exit code `0`; JSON summary shows `universe_size: 1`, `bars_upserted > 0`, and `fundamentals_inserted >= 1`.
- **Verify untracked ticker rejection.** Run `uv run us-market-flow --ticker ZZZZ --backfill-days 5 >"$EVIDENCE_DIR/us-flow-invalid.log" 2>&1; echo "exit=$?" | tee -a "$EVIDENCE_DIR/us-flow-invalid.log"`. Exits non-zero with a clear error indicating `ZZZZ` is not in the active tracked universe.
- **Confirm via read-only MCP price history.** Run `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call get_us_price_history --args '{"us_ticker":"TSM","days":30}' --out "$EVIDENCE_DIR/mcp-price-history-tsm.json"`. Exit code `0`, `"is_error": false`, and `result.bars` is non-empty in chronological order.

## Gotchas

- `us-market-flow` enforces `FINNHUB_MIN_INTERVAL_SECONDS` (default `1.05s`) between Finnhub calls. Always use `--ticker TSM` for fast verification unless explicitly testing a full 18-ticker sweep.
- If `ALPACA_API_KEY`, `ALPACA_API_SECRET`, or `FINNHUB_API_KEY` are blank, `us-market-flow` fails fast at startup. Report the missing credential precondition rather than skipping silently.
- By default, `us-market-flow` uses Alpaca's consolidated `sip` feed with `end = observed_at - 16 minutes`, which works on the free Alpaca Basic plan (ADR-0004). Setting `ALPACA_FEED=iex` is optional and surfaces IEX-only volume warnings.
