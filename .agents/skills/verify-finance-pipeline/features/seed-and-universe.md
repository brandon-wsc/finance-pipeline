# Seed & Tracked Universe

Seeding initializes the relational PostgreSQL schema (`btree_gist`, tables, and PiT/universe views), syncs the curated TW-to-US entity links seed idempotently, and exposes the resulting tracked universe through the read-only `finance-mcp` server.

## Sub-features

- `seed-apply` applies `schema.sql` and syncs all active rows from `data/seeds/tw_us_entity_links.json` into an empty database.
- `seed-idempotent` re-running `tw-seed-links` produces the exact same active link count without duplicating rows.
- `universe-all` returns all tracked US tickers (`tw_adr` + `us_supply_chain`) over `finance-mcp` `list_tracked_universe`.
- `universe-groups` filters the tracked universe to `tw_adr` (1:1 ADRs such as `TSM`, `UMC`, `ASX`, `CHT`, `IMOS`) or `us_supply_chain` (such as `NVDA`, `AAPL`, `AVGO`).

## How to get to it (user POV)

- Run `uv run tw-seed-links` in a terminal with `DATABASE_URL` configured.
- Call `list_tracked_universe` on the `finance-mcp` stdio MCP server with `group` set to `"all"`, `"tw_adr"`, or `"us_supply_chain"`.

## Driving it with verify-finance-pipeline

Preconditions:

- Isolated Postgres 16 is launched (`harness.sh launch --run-id "$RUN_ID"`), `state.env` is sourced, and `harness.sh doctor --run-id "$RUN_ID"` reports `"status": "ok"`.

- **Verify initial seed artifact.** Inspect `$EVIDENCE_DIR/launch-seed.json`. Run `cat "$EVIDENCE_DIR/launch-seed.json"`. Output is valid JSON with `"active_links_synced": 33` and `"signal_links_relinked": 0`.
- **Re-run seed for idempotency.** Run `uv run tw-seed-links | tee "$EVIDENCE_DIR/seed-rerun.json"`. Exit code `0`, `"active_links_synced": 33`, and no duplicate rows are created.
- **Query full universe via MCP.** Run `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call list_tracked_universe --args '{"group":"all"}' --out "$EVIDENCE_DIR/mcp-universe-all.json"`. Exit code `0`, `"is_error": false`, and `result` lists 18 tracked US tickers (5 `tw_adr` + 13 `us_supply_chain`) including `TSM` and `NVDA`.
- **Query ADR subset via MCP.** Run `uv run python .agents/skills/verify-finance-pipeline/scripts/mcp_call.py call list_tracked_universe --args '{"group":"tw_adr"}' --out "$EVIDENCE_DIR/mcp-universe-adr.json"`. Exit code `0`, `"is_error": false`, and every returned ticker is a 1:1 Taiwan ADR (`ASX`, `CHT`, `IMOS`, `TSM`, `UMC`).
- **Confirm read-only DB state.** Run `uv run python -c "import os, psycopg; c = psycopg.connect(os.environ['DATABASE_URL'], options='-c default_transaction_read_only=on'); print(c.execute('SELECT COUNT(*) FROM tw_us_entity_links WHERE active = TRUE').fetchone()[0])" | tee "$EVIDENCE_DIR/seed-db-count.txt"`. Output prints `33`.

## Gotchas

- `Settings` loads `.env` if an env var is unset, so forgetting `source "/tmp/finance-pipeline-verify-${RUN_ID}/state.env"` will silently target the developer's `.env` `DATABASE_URL`.
- `harness.sh doctor` derives the expected seed count dynamically from `data/seeds/tw_us_entity_links.json`; if the seed adds or removes tickers in a future PR, update only the illustrative counts in this feature doc.
- `list_tracked_universe` freshness fields (`latest_bar_date`, `latest_tw_period`, etc.) are `null` on a freshly seeded DB until `tw-revenue-flow` and `us-market-flow` ingest data; that is expected on a seed-only run.
