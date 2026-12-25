---
name: verify-finance-pipeline
description: "Verify finance-pipeline end-to-end against an isolated Postgres 16 instance: launch and seed from an empty DB, run doctor checks, drive the CLI entrypoints (tw-seed-links, tw-revenue-flow, us-market-flow, tw-query) and read-only stdio MCP server (finance-mcp), capture proof artifacts, and tear down cleanly."
---

# Verify finance-pipeline

Project-local verification harness for `finance-pipeline`. It proves user-facing behavior across the CLI entrypoints (`tw-seed-links`, `tw-revenue-flow`, `us-market-flow`, `tw-query`) and the read-only `stdio` MCP server (`finance-mcp`) against a disposable Docker PostgreSQL 16 instance, leaving the developer's `finance-pipeline-postgres` container (port `5433`) untouched.

Read the [feature map](features/README.md) before driving a feature.

## Surfaces & Isolation

- **Primary surfaces:**
  - CLI entrypoints installed via `pyproject.toml`: `tw-seed-links`, `tw-revenue-flow`, `us-market-flow`, `tw-query`.
  - Read-only `stdio` MCP server: `finance-mcp` (5 PostgreSQL-backed tools, `default_transaction_read_only=on`, zero live external API calls).
- **Isolation:** Every run allocates its own Docker `postgres:16` container (`finance-pipeline-verify-<run_id>`) on an ephemeral `127.0.0.1` port and its own `PREFECT_HOME` under `/tmp/finance-pipeline-verify-<run_id>/prefect`. Multiple runs can execute concurrently without colliding with each other or with the developer's `finance-pipeline-postgres` container.
- **External API boundary:** `tw-revenue-flow` reads `TWSE_OPENAPI_URL` / `TPEX_OPENAPI_URL`, and `us-market-flow` reads `ALPACA_DATA_URL` / `FINNHUB_BASE_URL`. Environment variables override `.env`. For deterministic or offline runs, override only those URLs at the HTTP boundary; never mock internal Python modules.

## Launch

Start an isolated Postgres 16 container, wait until it accepts real SQL queries (not just `pg_isready`), and apply `schema.sql` + `data/seeds/tw_us_entity_links.json` from an empty database:

```bash
RUN_ID="verify-$(date +%s)-$$"
.agents/skills/verify-finance-pipeline/scripts/harness.sh launch --run-id "$RUN_ID"
source "/tmp/finance-pipeline-verify-${RUN_ID}/state.env"
```

**Ready signal:** `harness.sh launch` exits `0` only after:
1. `pg_isready` succeeds inside the container,
2. `SELECT 1` succeeds over `DATABASE_URL` via `psycopg`, and
3. `uv run tw-seed-links` applies `schema.sql` (`btree_gist` + tables + views) and prints `active_links_synced` > 0 (saved to `$EVIDENCE_DIR/launch-seed.json`).

If `launch` fails partway through, it removes the container it started before exiting non-zero.

## Doctor

Run this read-only check before driving any feature, or whenever anything looks off:

```bash
.agents/skills/verify-finance-pipeline/scripts/harness.sh doctor --run-id "$RUN_ID"
```

**Passing criteria (all required, exit code `0`):**
- The recorded `CONTAINER_ID` is running and matches `finance-pipeline-verify-<run_id>`.
- `DATABASE_URL` accepts a read-only query (`default_transaction_read_only=on`).
- `btree_gist` extension and all core tables (`raw_revenue_snapshots`, `tw_monthly_revenue`, `tw_us_entity_links`, `cross_market_signals`, `signal_us_links`, `signal_quarantine`, `us_daily_bars`, `us_fundamentals_snapshots`, `us_sec_filings`) exist.
- Active `tw_us_entity_links` row count matches `data/seeds/tw_us_entity_links.json`.
- `uv run finance-mcp` responds over real `stdio` JSON-RPC `tools/list` with all 5 expected tools: `list_tracked_universe`, `get_us_ticker_brief`, `get_revenue_event_reactions`, `get_us_price_history`, `query_cross_market_signals`.

## Drive

Always source `/tmp/finance-pipeline-verify-${RUN_ID}/state.env` in the shell so `DATABASE_URL`, `PREFECT_HOME`, and `EVIDENCE_DIR` point to the isolated run.

- **Seed / re-sync entity links:**
  ```bash
  uv run tw-seed-links
  ```
- **TW revenue ingestion (Prefect flow):**
  ```bash
  uv run tw-revenue-flow
  uv run tw-revenue-flow --force-reprocess
  ```
- **US market ingestion (Prefect flow, requires `ALPACA_API_KEY`, `ALPACA_API_SECRET`, `FINNHUB_API_KEY`, or HTTP-boundary fixture URLs):**
  ```bash
  uv run us-market-flow --ticker TSM --backfill-days 30
  ```
- **Cross-market signal CLI query:**
  ```bash
  uv run tw-query --us-ticker TSM --as-of 2026-03-15 --json
  ```
- **Read-only `stdio` MCP server (`finance-mcp`):**
  ```bash
  uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py list-tools
  uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call list_tracked_universe \
    --args '{"group":"all"}' \
    --out "$EVIDENCE_DIR/mcp-list-tracked-universe.json"
  ```

Follow the feature recipes in [`features/README.md`](features/README.md) for exact preconditions, actions, and assertions.

## Evidence

- **Location:** `/tmp/finance-pipeline-verify-evidence/${RUN_ID}/` (`$EVIDENCE_DIR`). This directory lives outside the scratch directory so cleanup never removes proof artifacts.
- **Proof standards:**
  - Exercise the real CLI commands and real `finance-mcp` `stdio` protocol — never call internal store setters or test-only endpoints.
  - Capture both the action (command, arguments, stdout/stderr, exit code) and the resulting state (a read-only second view via `tw-query`, `finance-mcp`, or a read-only SQL count).
  - Record the feature ID and entry point alongside each artifact.
  - Mocks are permitted **only** at the external HTTP boundary (`TWSE_OPENAPI_URL`, `TPEX_OPENAPI_URL`, `ALPACA_DATA_URL`, `FINNHUB_BASE_URL`), never inside Python code. When using HTTP-boundary fixtures, note in the proof that live upstream connectivity was not exercised in that step.

## Cleanup

Tear down the isolated container and scratch state after verification (and after any failed iteration):

```bash
.agents/skills/verify-finance-pipeline/scripts/harness.sh cleanup --run-id "$RUN_ID"
```

- Kills and removes **only** the `CONTAINER_ID` recorded in `/tmp/finance-pipeline-verify-${RUN_ID}/state.env` (never kills by process name and never touches `finance-pipeline-postgres`).
- Deletes `/tmp/finance-pipeline-verify-${RUN_ID}` (`state.env` and `PREFECT_HOME`).
- Preserves `/tmp/finance-pipeline-verify-evidence/${RUN_ID}/`. Confirm the proof files still exist after cleanup.

## Helpers

Both shipped helpers are executable:

1. **`.agents/skills/verify-finance-pipeline/scripts/harness.sh`**
   - `harness.sh launch --run-id <id>` — start isolated Postgres 16, wait for SQL readiness, run `tw-seed-links`, write `state.env`.
   - `harness.sh doctor --run-id <id>` — read-only health check of container, DB schema/seed, and `finance-mcp` `tools/list`.
   - `harness.sh cleanup --run-id <id>` — remove only this run's container and scratch dir; preserve evidence dir.
2. **`.agents/skills/verify-finance-pipeline/scripts/mcp_call.py`**
   - `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py list-tools` — spawn `uv run finance-mcp` over stdio and print registered tools as JSON.
   - `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call <tool_name> [--args '<json>'] [--out <path>]` — invoke a tool over real stdio JSON-RPC, print structured JSON, and optionally save to `--out`.
