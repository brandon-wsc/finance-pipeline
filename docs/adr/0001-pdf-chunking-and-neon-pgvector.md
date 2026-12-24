# ADR-0001: Full-Page PDF Chunking, Derived English Chunks, and Neon pgvector

- **Status:** Accepted
- **Date:** 2026-12-24

## Context

Korean broker research reports from Naver Finance (especially industry and in-depth company reports) often place financial tables, earnings estimates, and US supply-chain readthroughs past page 3. Truncating extraction to the first 3 pages drops material evidence.

We also need two retrieval capabilities against the same PostgreSQL database (hosted on **Neon** for Prefect Cloud deployments):
1. **Deterministic US ticker lookup** via `signal_us_links` with look-ahead safety (`published_at <= as_of`).
2. **Hybrid RAG retrieval** (dense vector + lexical full-text search) scoped by US ticker and publication date.

At the same time, two constraints apply:
- **Compliance (`AGENTS.md` Hard Boundary #1):** Never store or redistribute raw broker PDFs or verbatim copyrighted broker report text in PostgreSQL or git.
- **Deployment weight:** The MVP targets **Prefect Cloud** (Managed Work Pool or lightweight container workers), where multi-gigabyte ML dependencies slow cold starts and bloat images.

## Decision

### 1. Full-Page Lightweight PDF Parsing (`PyMuPDF` + `pdfplumber`) with Explicit Docling Upgrade Path
- Parse **all pages** of each downloaded PDF in memory/tempdir (default `PDF_MAX_PAGES=0` meaning no page cap), stripping trailing Korean broker disclosure/compliance boilerplate pages (`Compliance Notice`, `투자등급`, `목표주가 추이`, etc.).
- Use **`PyMuPDF` + `pdfplumber`** for text and table extraction into compacted Markdown tables, paired with the table-preserving chunking algorithm proven in `hardened-doc-rag`:
  - Atomic `TableBlock` preservation (never split tables; oversized tables emit standalone).
  - Table whitespace compaction and caption/unit/footnote binding (English and Korean patterns such as `표`, `단위:`, `자료:`, `주:`).
  - Deferred heading flush (`max_tokens=512`, `overlap_tokens=64`) with heading breadcrumbs.
- **Upgrade trigger to Docling:** If future RAG evaluation shows that `PyMuPDF` + `pdfplumber` misses multi-column layouts, complex financial tables, or chart-only pages on Korean broker PDFs, swap the PDF-to-Markdown parser behind `extract_pdf_pages_markdown()` to **Docling** (`TableFormerMode.ACCURATE` + two-pass OCR) deployed via a custom Docker image on Cloud Run or a dedicated worker.

### 2. Derived English Analytical Chunks (`signal_chunks`)
- Never store verbatim Korean broker text in `signal_chunks`.
- After table-preserving chunking in memory, distill each chunk batch via LLM into a concise **derived English analytical passage** (preserving exact figures, units, forecast periods, and Markdown numeric tables with English labels), prefixed with a structured context header (`[YYYY-MM-DD | KR: <company> (<krx_code>) | Broker: <broker> | Period: <as_of_period> | Page <n> | Linked US: <tickers>]`).
- Embed derived English chunks with an OpenAI-compatible 1536-dimension embedding model (default `qwen/qwen3-embedding-8b` via OpenRouter).

### 3. Neon `pgvector` Hybrid RRF & DB Quarantine
- Store chunks in `signal_chunks` with:
  - `embedding vector(1536) NOT NULL` indexed via a half-precision HNSW expression index (`(embedding::halfvec(1536)) halfvec_cosine_ops`, `m=16, ef_construction=64`), keeping full `vector(1536)` for exact top-K rescoring.
  - `content_tsv tsvector GENERATED ALWAYS AS (to_tsvector('english', content)) STORED` with a GIN index.
  - `UNIQUE (signal_id, chunk_index)` and `ON DELETE CASCADE` on `signal_id` for deterministic idempotency.
- Run hybrid retrieval with `SET LOCAL hnsw.iterative_scan = relaxed_order`, separate unmaterialized `dense` and `lexical` CTEs, OR-joined `to_tsquery('english', ...)`, dynamically omitted `WHERE` filters (`EXISTS` on `signal_us_links` for `us_ticker` and `cross_market_signals` for `published_at <= as_of`), and RRF (`k=60`) + exact cosine rescore.
- Record unreadable/scanned PDFs in `signal_quarantine` (metadata + reason + `source_url` only, no raw PDF) so quarantine outcomes survive ephemeral Prefect Cloud containers.

## Consequences

- **Positive:** Lightweight pure-wheel install suitable for Prefect Cloud; 100% compliant with Hard Boundary #1; native English Postgres FTS + halfvec HNSW halves Neon index RAM; parser interface stays swappable for Docling.
- **Trade-offs:** Distilling full-page chunks adds an extra cheap LLM pass per new report (mitigated by skipping already-ingested `source_doc_id`s before download/extraction); complex multi-column Korean tables may still require migrating to Docling after eval.
