# TW Monthly Revenue Ingestion

TW monthly revenue ingestion fetches official TWSE (`t187ap05_L`) and TPEx (`mopsfin_t187ap05_O`) OpenAPI payloads via Prefect, archives immutable snapshots, upserts SCD Type 2 canonical revenue rows, and emits deterministic cross-market US signals with Jan–Feb LNY denoising.

## Sub-features

- `tw-ingest-daily` ingests both TWSE and TPEx snapshots into `raw_revenue_snapshots`, `tw_monthly_revenue`, `cross_market_signals`, and `signal_us_links`.
- `tw-ingest-idempotent` re-running `tw-revenue-flow` against identical upstream payloads skips snapshot reprocessing (`snapshot_skipped: true`) without duplicating rows or signals.
- `tw-ingest-force-reprocess` running `tw-revenue-flow --force-reprocess` re-evaluates signal generation even when the snapshot hash matches.
- `tw-lny-denoising` flags standalone Jan/Feb signals as `lny_distorted` with `impact_direction = 'neutral'` and emits a separate `lny_combined_jan_feb` signal on Feb observation without mutating prior Jan signals.

## How to get to it (user POV)

- Run `uv run tw-revenue-flow` in a terminal with `DATABASE_URL` configured.
- Run `uv run tw-revenue-flow --force-reprocess` to re-run signal generation and clear resolved quarantine rows.

## Driving it with verify-finance-pipeline

Preconditions:

- Isolated Postgres 16 is launched (`harness.sh launch --run-id "$RUN_ID"`), `state.env` is sourced, and `harness.sh doctor --run-id "$RUN_ID"` reports `"status": "ok"`.
- Either outbound HTTPS access to TWSE/TPEx OpenAPI is available, OR `TWSE_OPENAPI_URL` and `TPEX_OPENAPI_URL` are pointed at a local HTTP fixture server at the production HTTP boundary.

- **Run daily TW ingestion.** Run `uv run tw-revenue-flow | tee "$EVIDENCE_DIR/tw-flow-run1.json"`. Exit code `0`; JSON summary contains `results` for both `TWSE` and `TPEX` with `snapshot_skipped: false`, `rows_inserted > 0`, and `signals_emitted > 0`.
- **Verify idempotency on second run.** Run `uv run tw-revenue-flow | tee "$EVIDENCE_DIR/tw-flow-run2.json"`. Exit code `0`; both markets report `snapshot_skipped: true` and `rows_inserted: 0`.
- **Verify `--force-reprocess`.** Run `uv run tw-revenue-flow --force-reprocess | tee "$EVIDENCE_DIR/tw-flow-reprocess.json"`. Exit code `0`; both markets report `snapshot_skipped: false`, `rows_inserted: 0`, and no duplicate `cross_market_signals` rows are created.
- **Confirm via read-only CLI view.** Run `uv run tw-query --us-ticker TSM --json | tee "$EVIDENCE_DIR/tw-query-tsm.json"`. Exit code `0`; returns at least one signal linked to `TSM` with `source_ticker: "2330"`.

## Gotchas

- TWSE and TPEx OpenAPI endpoints serve only the latest filing period and can occasionally rate-limit or time out outside Asia/Taipei business hours; if unreachable, report the failure rather than silently weakening the run.
- Setting `PREFECT_HOME` from `state.env` is required so Prefect's local SQLite state does not lock against other terminal runs.
- Standalone Jan/Feb signals are excluded by default in `tw-query` (`--include-lny-distorted` reveals them). If the live upstream period happens to be January, `tw-query --us-ticker TSM --json` returns `[]` unless `--include-lny-distorted` is passed.
