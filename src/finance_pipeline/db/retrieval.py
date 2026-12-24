from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import datetime
from typing import Any, LiteralString, cast

from psycopg.rows import dict_row

from finance_pipeline.db.connection import get_connection
from finance_pipeline.models import RetrievedChunk
from finance_pipeline.tasks.embeddings import format_pgvector

_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "how",
        "in",
        "is",
        "it",
        "of",
        "on",
        "or",
        "that",
        "the",
        "this",
        "to",
        "what",
        "when",
        "where",
        "which",
        "who",
        "why",
        "with",
    }
)


def build_lexical_tsquery(query_text: str, max_terms: int = 24) -> str:
    """Build an OR-joined Postgres tsquery string (avoids strict-AND websearch_to_tsquery misses)."""
    terms: list[str] = []
    seen: set[str] = set()
    for match in _TOKEN_RE.finditer(query_text.lower()):
        token = match.group(0)
        if len(token) < 2 or token in _STOPWORDS or token in seen:
            continue
        seen.add(token)
        terms.append(token)
        if len(terms) >= max_terms:
            break
    return " | ".join(terms)


def build_hybrid_retrieval_sql(
    *,
    has_us_ticker: bool,
    has_as_of: bool,
    has_lexical: bool,
    rrf_k: int = 60,
) -> LiteralString:
    """Build dynamic unmaterialized dense + lexical RRF SQL (hardened-doc-rag ADR-0002 pattern)."""
    filters: list[str] = []
    if has_us_ticker:
        filters.append(
            "EXISTS (SELECT 1 FROM signal_us_links l "
            "WHERE l.signal_id = sc.signal_id AND l.us_ticker = %(us_ticker)s)"
        )
    if has_as_of:
        filters.append(
            "EXISTS (SELECT 1 FROM cross_market_signals s "
            "WHERE s.id = sc.signal_id AND s.published_at <= %(as_of)s)"
        )
    where_clause = f"WHERE {' AND '.join(filters)}" if filters else ""
    lexical_and = f"AND {' AND '.join(filters)}" if filters else ""

    if has_lexical:
        lexical_cte = f"""
        lexical AS (
            SELECT
                sc.id AS chunk_id,
                ts_rank_cd(sc.content_tsv, to_tsquery('english', %(tsquery)s), 1 | 32) AS lexical_score,
                ROW_NUMBER() OVER (
                    ORDER BY ts_rank_cd(sc.content_tsv, to_tsquery('english', %(tsquery)s), 1 | 32) DESC, sc.id
                ) AS lexical_rank
            FROM signal_chunks sc
            WHERE sc.content_tsv @@ to_tsquery('english', %(tsquery)s)
            {lexical_and}
            ORDER BY ts_rank_cd(sc.content_tsv, to_tsquery('english', %(tsquery)s), 1 | 32) DESC, sc.id
            LIMIT %(candidate_limit)s
        ),
        """
        fused_cte = f"""
        fused AS (
            SELECT
                COALESCE(d.chunk_id, l.chunk_id) AS chunk_id,
                COALESCE(l.lexical_score, 0.0) AS lexical_score,
                COALESCE(1.0 / ({rrf_k} + d.dense_rank), 0.0)
                    + COALESCE(1.0 / ({rrf_k} + l.lexical_rank), 0.0) AS rrf_score
            FROM dense d
            FULL OUTER JOIN lexical l ON d.chunk_id = l.chunk_id
        )
        """
    else:
        lexical_cte = ""
        fused_cte = f"""
        fused AS (
            SELECT
                d.chunk_id,
                0.0::double precision AS lexical_score,
                1.0 / ({rrf_k} + d.dense_rank) AS rrf_score
            FROM dense d
        )
        """

    sql = f"""
    WITH dense AS (
        SELECT
            sc.id AS chunk_id,
            ROW_NUMBER() OVER (
                ORDER BY (sc.embedding::halfvec(1536)) <=> %(embedding)s::halfvec(1536), sc.id
            ) AS dense_rank
        FROM signal_chunks sc
        {where_clause}
        ORDER BY (sc.embedding::halfvec(1536)) <=> %(embedding)s::halfvec(1536), sc.id
        LIMIT %(candidate_limit)s
    ),
    {lexical_cte}
    {fused_cte}
    SELECT
        sc.id AS chunk_id,
        sc.signal_id,
        s.source_doc_id,
        s.source_name,
        s.title,
        s.broker,
        s.source_url,
        s.published_at,
        s.as_of_period,
        sc.page_number,
        sc.chunk_index,
        sc.has_table,
        sc.content,
        COALESCE(
            ARRAY(
                SELECT l.us_ticker
                FROM signal_us_links l
                WHERE l.signal_id = sc.signal_id
                ORDER BY l.us_ticker
            ),
            ARRAY[]::text[]
        ) AS us_tickers,
        1.0 - (sc.embedding <=> %(embedding)s::vector) AS dense_similarity,
        f.lexical_score,
        f.rrf_score
    FROM fused f
    JOIN signal_chunks sc ON sc.id = f.chunk_id
    JOIN cross_market_signals s ON s.id = sc.signal_id
    ORDER BY f.rrf_score DESC, dense_similarity DESC
    LIMIT %(top_k)s;
    """
    return cast(LiteralString, sql)


def hybrid_search_chunks(
    database_url: str,
    query_text: str,
    query_embedding: Sequence[float],
    *,
    us_ticker: str | None = None,
    as_of: datetime | None = None,
    top_k: int = 8,
    candidate_limit: int = 40,
) -> list[RetrievedChunk]:
    """Run hybrid dense + lexical RRF search scoped by optional US ticker and as-of timestamp."""
    normalized_ticker = us_ticker.strip().upper() if us_ticker else None
    tsquery = build_lexical_tsquery(query_text)
    sql = build_hybrid_retrieval_sql(
        has_us_ticker=normalized_ticker is not None,
        has_as_of=as_of is not None,
        has_lexical=bool(tsquery),
    )

    params: dict[str, Any] = {
        "embedding": format_pgvector(query_embedding),
        "candidate_limit": candidate_limit,
        "top_k": top_k,
    }
    if normalized_ticker is not None:
        params["us_ticker"] = normalized_ticker
    if as_of is not None:
        params["as_of"] = as_of
    if tsquery:
        params["tsquery"] = tsquery

    with get_connection(database_url) as conn, conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SET LOCAL hnsw.iterative_scan = relaxed_order;")
        cur.execute(sql, params)
        rows = cur.fetchall()

    return [RetrievedChunk.model_validate(row) for row in rows]
