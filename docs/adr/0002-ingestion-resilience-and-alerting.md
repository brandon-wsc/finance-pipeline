# ADR-0002: Ingestion Resilience, Quarantine Semantics, and Prefect Cloud Alerting

- **Status:** Accepted
- **Date:** 2026-12-25

## Context

`tw_revenue_flow` runs daily on Prefect Cloud (`default-managed-pool`) against two independent official endpoints: TWSE OpenAPI (`t187ap05_L`) and TPEx OpenAPI (`mopsfin_t187ap05_O`). A single malformed company row must not abort ingestion of the other ~1,800 issuers, and an outage on one exchange must not prevent flushing the healthy exchange's snapshot. Conversely, an exchange outage or empty OpenAPI payload must fail the Prefect flow loudly so Prefect Cloud Email Automation fires.

## Decision

1. **Three-way error classification at boundaries:**
   - **Transient HTTP errors** (`429`, `5xx`, network timeouts): bounded exponential backoff inside `RevenuePipeline._fetch_market` (single retry layer; no Prefect `@task` retry multiplier).
   - **Per-row parse errors (Quarantined Row):** invalid ROC date/period, missing company code/name, or non-finite numeric string. Isolate into `signal_quarantine` (retaining `raw_row` JSON under Taiwan Open Government Data License) and continue ingesting healthy rows in the same snapshot. On `--force-reprocess`, delete resolved quarantine rows in the same transaction.
   - **Systemic errors:** exhausted HTTP retries, non-JSON or empty OpenAPI array, or database failure on either exchange.
2. **Per-exchange isolation with flush-before-raise:**
   - Fetch, parse, and atomically commit each exchange (`TWSE`, `TPEX`) independently inside its own PostgreSQL transaction guarded by a per-market `pg_advisory_xact_lock`.
   - After attempting all exchanges and flushing every healthy exchange, raise `SystemicIngestionError` if any exchange failed so Prefect Cloud marks the run `Failed` and triggers Email Automation.
3. **Single retry layer:**
   - Keep retries solely in `RevenuePipeline._fetch_market`; `tw_revenue_flow` is a thin `@flow` shell with zero retry wrappers.
