# ADR-0002: Ingestion Resilience, Quarantine Semantics, and Prefect Cloud Alerting

- **Status:** Accepted
- **Date:** 2026-12-24

## Context

`kr_research_flow` runs daily on Prefect Cloud (`default-managed-pool`). Previously, transient HTTP errors (`502/504`, network timeouts) or single-report LLM output errors crashed the entire flow before `upsert_signals` ran, losing already-extracted signals. Conversely, tripping the Naver `403/429` circuit breaker or fetching zero listings exited `Completed`, silently hiding systemic outages. In addition, Prefect task retries multiplied inner HTTP backoff, and `signal_quarantine` rows were re-downloaded on every scheduled run.

## Decision

1. **Three-way error classification at boundaries:**
   - **Transient errors** (`502/503/504`, network timeouts, transient LLM `429`/5xx): bounded inner backoff, then skip the single report without quarantining so the next scheduled run retries it via idempotent `source_doc_id` lookup.
   - **Permanent report errors (Quarantined Report):** missing PDF URL, non-`%PDF-` payload, unreadable/scanned PDF, or invalid LLM JSON/schema output. Record in `signal_quarantine`, continue the batch, and skip quarantined `source_doc_id`s on subsequent runs when `force_reprocess=False`. On a successful `--force-reprocess` upsert, delete the stale `signal_quarantine` row in the same Postgres transaction.
   - **Systemic errors:** Naver circuit breaker (2 consecutive `403/429`), zero listings on any `report_type`, DB failures, LLM/embedding auth or billing errors (`401/402/403`), or 2 consecutive transient LLM/embedding failures.
2. **Micro-batch upsert with `try/finally` flush and fail-loud alerting:**
   - Buffer extracted signals and flush every `UPSERT_BATCH_SIZE` reports (default `5`) and always in `finally`.
   - When one `report_type` fails listing fetch (or returns zero listings), still process and upsert healthy `report_type`s first.
   - After flushing all succeeded signals, raise `SystemicIngestionError` so Prefect Cloud marks the run `Failed` and triggers Email Automation without embedding SMTP credentials in the repository.
3. **Single retry layer:**
   - Remove Prefect `@task(retries=...)` from HTTP and LLM tasks so backoff is controlled in one place and never multiplies against Naver's WAF or retries `401` errors.
