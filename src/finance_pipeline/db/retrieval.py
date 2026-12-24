from __future__ import annotations

import argparse
import json
import re
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any, LiteralString, cast
from zoneinfo import ZoneInfo

from psycopg.rows import dict_row

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.db.connection import get_connection
from finance_pipeline.errors import LLMSystemicError, LLMTransientError
from finance_pipeline.models import RetrievedChunk
from finance_pipeline.tasks.embeddings import embed_texts, format_pgvector

_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_DEFAULT_TOP_K = 8
_DEFAULT_CANDIDATE_LIMIT = 40
_EXCERPT_CHARS = 400
# Naver report dates are KST; a date-only look-ahead cutoff must not spill into the next KST day.
_SEOUL_TZ = ZoneInfo("Asia/Seoul")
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
    top_k: int = _DEFAULT_TOP_K,
    candidate_limit: int = _DEFAULT_CANDIDATE_LIMIT,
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


def parse_as_of(value: str) -> datetime:
    """Parse YYYY-MM-DD as end-of-day KST, or an ISO datetime (naive treated as UTC)."""
    candidate = value.strip()
    if not candidate:
        raise ValueError("as-of value must not be empty")
    invalid = f"Invalid as-of value {value!r}; expected YYYY-MM-DD or ISO datetime"
    if _DATE_ONLY_RE.fullmatch(candidate):
        try:
            day = datetime.strptime(candidate, "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError(invalid) from exc
        return day.replace(
            hour=23, minute=59, second=59, microsecond=999999, tzinfo=_SEOUL_TZ
        )
    try:
        parsed = datetime.fromisoformat(candidate)
    except ValueError as exc:
        raise ValueError(invalid) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed


def run_query(
    query_text: str,
    *,
    settings: Settings | None = None,
    database_url: str | None = None,
    us_ticker: str | None = None,
    as_of: datetime | None = None,
    top_k: int = _DEFAULT_TOP_K,
    embed_fn: Callable[[str], list[float]] | None = None,
) -> list[RetrievedChunk]:
    """Embed a free-text query and run hybrid dense + lexical retrieval."""
    if not query_text.strip():
        raise ValueError("query_text must not be empty")
    if top_k < 1:
        raise ValueError("top_k must be at least 1")

    resolved_settings = settings or get_settings()
    resolved_db_url = database_url or resolved_settings.database_url
    query_embedding = (
        embed_fn(query_text)
        if embed_fn is not None
        else embed_texts([query_text], resolved_settings)[0]
    )
    if len(query_embedding) != resolved_settings.embedding_dimensions:
        raise ValueError(
            f"Query embedding has {len(query_embedding)} dims, "
            f"expected {resolved_settings.embedding_dimensions}"
        )
    return hybrid_search_chunks(
        resolved_db_url,
        query_text,
        query_embedding,
        us_ticker=us_ticker,
        as_of=as_of,
        top_k=top_k,
        candidate_limit=max(_DEFAULT_CANDIDATE_LIMIT, top_k),
    )


def _format_excerpt(content: str) -> str:
    collapsed = " ".join(content.split())
    if len(collapsed) <= _EXCERPT_CHARS:
        return collapsed
    return collapsed[:_EXCERPT_CHARS].rstrip() + "..."


def format_results(results: Sequence[RetrievedChunk]) -> str:
    """Render retrieval hits as plain text: a header line plus an indented excerpt each."""
    if not results:
        return "(no results)"
    blocks: list[str] = []
    for rank, chunk in enumerate(results, start=1):
        tickers = ",".join(chunk.us_tickers) if chunk.us_tickers else "-"
        header = (
            f"[{rank}] {chunk.published_at.astimezone(_SEOUL_TZ).date().isoformat()} | "
            f"{chunk.source_name or '-'} | tickers={tickers} | doc={chunk.source_doc_id} | "
            f"page={chunk.page_number} | chunk={chunk.chunk_index} | "
            f"rrf={chunk.rrf_score:.4f} | dense={chunk.dense_similarity:.4f} | "
            f"lexical={chunk.lexical_score:.4f}"
        )
        blocks.append(f"{header}\n    {_format_excerpt(chunk.content)}")
    return "\n\n".join(blocks)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="kr-query",
        description="Hybrid dense + lexical search over stored Korean broker research chunks.",
    )
    parser.add_argument("query", help="Query text to search for.")
    parser.add_argument(
        "--us-ticker",
        default=None,
        help="Only return chunks linked to this US ticker.",
    )
    parser.add_argument(
        "--as-of",
        default=None,
        help=(
            "Look-ahead cutoff: only signals published at or before this ISO datetime "
            "(a bare YYYY-MM-DD means end of that day KST)."
        ),
    )
    parser.add_argument(
        "--top-k",
        type=int,
        default=_DEFAULT_TOP_K,
        help="Maximum number of chunks to return.",
    )
    parser.add_argument("--json", action="store_true", help="Print results as JSON.")
    return parser


def main() -> None:
    parser = _build_parser()
    args = parser.parse_args()

    as_of: datetime | None = None
    if args.as_of is not None:
        try:
            as_of = parse_as_of(args.as_of)
        except ValueError as exc:
            parser.error(str(exc))

    try:
        results = run_query(
            args.query,
            us_ticker=args.us_ticker,
            as_of=as_of,
            top_k=args.top_k,
        )
    except (ValueError, LLMSystemicError, LLMTransientError) as exc:
        parser.error(str(exc))

    if args.json:
        print(
            json.dumps(
                [result.model_dump(mode="json") for result in results],
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        print(format_results(results))


if __name__ == "__main__":
    main()
