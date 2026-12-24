# Domain Glossary

Canonical domain terms for `finance-pipeline`. Terms only — no implementation details.

- **Cross-Market Signal**: Structured intelligence envelope distilled from a non-US broker research report (currently Korean broker reports on Naver Finance) with metadata, English summary, tags, and look-ahead-safe timing.
- **ADR 1:1 Mapping**: Direct deterministic mapping from a 6-digit KRX equity code to its US-listed American Depositary Receipt ticker via the static ADR lookup table.
- **Signal US Link**: Many-to-many attribution record connecting a cross-market signal to a US ticker with mapping type, confidence, directional impact, relationship, and supporting evidence quote.
- **Look-Ahead Safety**: Separation of report publication timestamp (`published_at`) from the reporting or forecast horizon (`as_of_period`), keeping directional impact (`impact_direction`) scoped per US ticker link rather than on the report envelope.
- **Quarantined PDF**: A downloaded broker PDF that yields no extractable text (e.g., scanned image-only or corrupted) and is recorded in quarantine metadata without failing the batch or storing the raw PDF.
- **Signal Chunk**: A derived English analytical passage (with context header, page reference, and optional numeric table) distilled from a full broker report and embedded into `pgvector` for hybrid RAG retrieval.
- **Hybrid Retrieval**: Combined dense vector similarity and English full-text search fused via Reciprocal Rank Fusion (RRF), scoped by US ticker links and look-ahead-safe publication timestamps.
