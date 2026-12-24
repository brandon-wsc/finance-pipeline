from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

from prefect import task
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from finance_pipeline.config import get_settings
from finance_pipeline.db.connection import ensure_schema, get_connection
from finance_pipeline.models import (
    AdrMapRow,
    ExtractedSignal,
    ImpactDirection,
    ReportListing,
    UpsertSummary,
    USLinkCandidate,
)
from finance_pipeline.tasks.embeddings import format_pgvector

TICKER_RE = re.compile(r"^[A-Z]{1,5}(?:\.[A-Z])?$")

SELECT_EXISTING_DOCS_SQL = """
SELECT source_doc_id
FROM cross_market_signals
WHERE source_market = %(source_market)s
  AND source_doc_id = ANY(%(doc_ids)s)
UNION
SELECT source_doc_id
FROM signal_quarantine
WHERE source_market = %(source_market)s
  AND source_doc_id = ANY(%(doc_ids)s);
"""

DELETE_QUARANTINE_SQL = """
DELETE FROM signal_quarantine
WHERE source_market = %(source_market)s
  AND source_doc_id = %(source_doc_id)s;
"""

UPSERT_QUARANTINE_SQL = """
INSERT INTO signal_quarantine (
    source_market,
    source_doc_id,
    source_url,
    reason,
    quarantined_at
)
VALUES (
    %(source_market)s,
    %(source_doc_id)s,
    %(source_url)s,
    %(reason)s,
    NOW()
)
ON CONFLICT (source_market, source_doc_id) DO UPDATE SET
    source_url = EXCLUDED.source_url,
    reason = EXCLUDED.reason,
    quarantined_at = NOW();
"""

SELECT_ADR_SQL = """
SELECT krx_code, kr_name, us_ticker, exchange, adr_ratio
FROM kr_us_adr_map
WHERE krx_code = %(krx_code)s;
"""

UPSERT_SIGNAL_SQL = """
INSERT INTO cross_market_signals (
    source_market,
    source_doc_id,
    report_type,
    source_ticker,
    source_name,
    title,
    broker,
    source_url,
    published_at,
    as_of_period,
    english_summary,
    tags,
    payload,
    updated_at
)
VALUES (
    %(source_market)s,
    %(source_doc_id)s,
    %(report_type)s,
    %(source_ticker)s,
    %(source_name)s,
    %(title)s,
    %(broker)s,
    %(source_url)s,
    %(published_at)s,
    %(as_of_period)s,
    %(english_summary)s,
    %(tags)s,
    %(payload)s,
    NOW()
)
ON CONFLICT (source_market, source_doc_id) DO UPDATE SET
    report_type = EXCLUDED.report_type,
    source_ticker = EXCLUDED.source_ticker,
    source_name = EXCLUDED.source_name,
    title = EXCLUDED.title,
    broker = EXCLUDED.broker,
    source_url = EXCLUDED.source_url,
    published_at = EXCLUDED.published_at,
    as_of_period = EXCLUDED.as_of_period,
    english_summary = EXCLUDED.english_summary,
    tags = EXCLUDED.tags,
    payload = EXCLUDED.payload,
    updated_at = NOW()
RETURNING id;
"""

UPSERT_LINK_SQL = """
INSERT INTO signal_us_links (
    signal_id,
    us_ticker,
    us_company_id,
    mapping_type,
    confidence,
    impact_direction,
    relationship,
    evidence_quote,
    updated_at
)
VALUES (
    %(signal_id)s,
    %(us_ticker)s,
    NULL,
    %(mapping_type)s,
    %(confidence)s,
    %(impact_direction)s,
    %(relationship)s,
    %(evidence_quote)s,
    NOW()
)
ON CONFLICT (signal_id, us_ticker) DO UPDATE SET
    mapping_type = EXCLUDED.mapping_type,
    confidence = EXCLUDED.confidence,
    impact_direction = EXCLUDED.impact_direction,
    relationship = EXCLUDED.relationship,
    evidence_quote = EXCLUDED.evidence_quote,
    updated_at = NOW();
"""

DELETE_SIGNAL_CHUNKS_SQL = """
DELETE FROM signal_chunks WHERE signal_id = %(signal_id)s;
"""

INSERT_SIGNAL_CHUNK_SQL = """
INSERT INTO signal_chunks (
    signal_id,
    page_number,
    chunk_index,
    has_table,
    content,
    embedding
)
VALUES (
    %(signal_id)s,
    %(page_number)s,
    %(chunk_index)s,
    %(has_table)s,
    %(content)s,
    %(embedding)s::vector
);
"""


def get_existing_doc_ids(
    database_url: str,
    doc_ids: Sequence[str],
    source_market: str = "KR",
) -> set[str]:
    """Return the subset of `doc_ids` already present in `cross_market_signals` or `signal_quarantine`."""
    if not doc_ids:
        return set()
    with get_connection(database_url) as conn, conn.cursor() as cur:
        cur.execute(
            SELECT_EXISTING_DOCS_SQL,
            {"source_market": source_market, "doc_ids": list(doc_ids)},
        )
        return {str(row[0]) for row in cur.fetchall()}


def record_quarantine(
    database_url: str,
    listing: ReportListing,
    reason: str,
    source_market: str = "KR",
) -> None:
    """Persist quarantine metadata (no raw PDF) so failures are visible on Prefect Cloud."""
    with get_connection(database_url) as conn, conn.cursor() as cur:
        cur.execute(
            UPSERT_QUARANTINE_SQL,
            {
                "source_market": source_market,
                "source_doc_id": listing.doc_id,
                "source_url": listing.detail_url,
                "reason": reason,
            },
        )
        conn.commit()


def _infer_adr_direction(rating: str | None) -> ImpactDirection:
    if not rating:
        return "neutral"
    lowered = rating.strip().lower()
    if any(token in lowered for token in ("buy", "매수", "outperform", "overweight")):
        return "positive"
    if any(token in lowered for token in ("sell", "매도", "underperform", "underweight")):
        return "negative"
    return "neutral"


def merge_us_links(
    adr_match: AdrMapRow | None,
    llm_links: list[USLinkCandidate],
    rating: str | None = None,
) -> list[USLinkCandidate]:
    """Apply 1:1 ADR match first, then merge LLM links deduplicated by uppercased us_ticker."""
    merged: dict[str, USLinkCandidate] = {}

    if adr_match is not None:
        ticker = adr_match.us_ticker.strip().upper()
        merged[ticker] = USLinkCandidate(
            us_ticker=ticker,
            mapping_type="adr_1to1",
            confidence=1.0,
            impact_direction=_infer_adr_direction(rating),
            relationship=(
                f"1:1 US ADR for {adr_match.kr_name} ({adr_match.krx_code}) "
                f"on {adr_match.exchange} (ratio {adr_match.adr_ratio})"
            ),
            evidence_quote=f"Static ADR mapping: KRX {adr_match.krx_code} -> {ticker}",
        )

    for candidate in llm_links:
        ticker = candidate.us_ticker.strip().upper()
        if not TICKER_RE.fullmatch(ticker):
            continue
        if ticker in merged:
            existing = merged[ticker]
            if existing.mapping_type == "adr_1to1":
                merged[ticker] = existing.model_copy(
                    update={
                        "impact_direction": (
                            candidate.impact_direction
                            if existing.impact_direction == "neutral"
                            else existing.impact_direction
                        ),
                        "evidence_quote": candidate.evidence_quote or existing.evidence_quote,
                    }
                )
            elif candidate.confidence > existing.confidence:
                merged[ticker] = candidate.model_copy(update={"us_ticker": ticker})
            continue

        merged[ticker] = candidate.model_copy(update={"us_ticker": ticker})

    return list(merged.values())


def _build_signal_payload(signal: ExtractedSignal) -> dict[str, Any]:
    return {
        "rating": signal.extracted.rating,
        "target_price_krw": signal.extracted.target_price_krw,
        "key_catalysts": signal.extracted.key_catalysts,
        "risks": signal.extracted.risks,
        "published_date": signal.listing.published_date,
        "detail_url": signal.listing.detail_url,
        "total_pages": signal.total_pages,
        "page_count_extracted": signal.page_count_extracted,
        "chunk_count": len(signal.chunks),
    }


@task(name="upsert-signals", retries=2, retry_delay_seconds=3)
def upsert_signals(
    signals: list[ExtractedSignal],
    database_url: str | None = None,
) -> UpsertSummary:
    settings = get_settings()
    resolved_db_url = database_url or settings.database_url
    ensure_schema(resolved_db_url)

    summary = UpsertSummary()

    with get_connection(resolved_db_url) as conn:
        with conn.cursor(row_factory=dict_row) as cur:
            for signal in signals:
                adr_match: AdrMapRow | None = None
                if signal.listing.krx_code:
                    cur.execute(SELECT_ADR_SQL, {"krx_code": signal.listing.krx_code})
                    row = cur.fetchone()
                    if row is not None:
                        adr_match = AdrMapRow.model_validate(row)

                cur.execute(
                    UPSERT_SIGNAL_SQL,
                    {
                        "source_market": "KR",
                        "source_doc_id": signal.listing.doc_id,
                        "report_type": signal.listing.report_type,
                        "source_ticker": signal.listing.krx_code,
                        "source_name": signal.listing.subject_name,
                        "title": signal.listing.title,
                        "broker": signal.extracted.broker or signal.listing.broker,
                        "source_url": signal.listing.detail_url,
                        "published_at": signal.listing.published_at,
                        "as_of_period": (
                            signal.extracted.as_of_period or signal.listing.published_month
                        ),
                        "english_summary": signal.extracted.english_summary,
                        "tags": signal.extracted.tags,
                        "payload": Jsonb(_build_signal_payload(signal)),
                    },
                )
                returned = cur.fetchone()
                if returned is None:
                    raise RuntimeError(
                        f"Upsert failed to return id for {signal.listing.doc_id}"
                    )
                signal_id = int(returned["id"])
                cur.execute(
                    DELETE_QUARANTINE_SQL,
                    {
                        "source_market": "KR",
                        "source_doc_id": signal.listing.doc_id,
                    },
                )
                summary.signals_upserted += 1
                summary.signal_ids.append(signal_id)

                links = merge_us_links(
                    adr_match=adr_match,
                    llm_links=signal.extracted.us_links,
                    rating=signal.extracted.rating,
                )
                for link in links:
                    cur.execute(
                        UPSERT_LINK_SQL,
                        {
                            "signal_id": signal_id,
                            "us_ticker": link.us_ticker,
                            "mapping_type": link.mapping_type,
                            "confidence": link.confidence,
                            "impact_direction": link.impact_direction,
                            "relationship": link.relationship,
                            "evidence_quote": link.evidence_quote,
                        },
                    )
                    summary.links_upserted += 1

                cur.execute(DELETE_SIGNAL_CHUNKS_SQL, {"signal_id": signal_id})
                for chunk in signal.chunks:
                    cur.execute(
                        INSERT_SIGNAL_CHUNK_SQL,
                        {
                            "signal_id": signal_id,
                            "page_number": chunk.page_number,
                            "chunk_index": chunk.chunk_index,
                            "has_table": chunk.has_table,
                            "content": chunk.content,
                            "embedding": format_pgvector(chunk.embedding),
                        },
                    )
                    summary.chunks_upserted += 1
        conn.commit()

    return summary
