from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

import pytest

from finance_pipeline.config import Settings
from finance_pipeline.db.retrieval import (
    build_hybrid_retrieval_sql,
    build_lexical_tsquery,
    format_results,
    parse_as_of,
    run_query,
)
from finance_pipeline.models import RetrievedChunk
from finance_pipeline.tasks.embeddings import format_pgvector


def test_build_lexical_tsquery_or_joins_and_removes_stopwords() -> None:
    assert build_lexical_tsquery("What is the NVDA HBM3E supply risk in 2026?") == (
        "nvda | hbm3e | supply | risk | 2026"
    )
    assert build_lexical_tsquery("a the of in") == ""


def test_build_hybrid_retrieval_sql_dynamic_predicates_and_halfvec() -> None:
    sql_filtered = build_hybrid_retrieval_sql(
        has_us_ticker=True,
        has_as_of=True,
        has_lexical=True,
    )
    assert "IS NULL OR" not in sql_filtered
    assert "signal_us_links" in sql_filtered
    assert "l.us_ticker = %(us_ticker)s" in sql_filtered
    assert "s.published_at <= %(as_of)s" in sql_filtered
    assert "halfvec(1536)" in sql_filtered
    assert "sc.embedding <=> %(embedding)s::vector" in sql_filtered
    assert "to_tsquery('english', %(tsquery)s)" in sql_filtered

    sql_dense_only = build_hybrid_retrieval_sql(
        has_us_ticker=False,
        has_as_of=False,
        has_lexical=False,
    )
    assert "signal_us_links l WHERE l.signal_id = sc.signal_id AND" not in sql_dense_only
    assert "to_tsquery" not in sql_dense_only


def test_format_pgvector_literal() -> None:
    assert format_pgvector([0.1, -0.25, 1.0]) == "[0.10000000,-0.25000000,1.00000000]"


def test_parse_as_of_date_datetime_naive_and_invalid() -> None:
    assert parse_as_of("2026-12-24") == datetime(
        2026, 12, 24, 23, 59, 59, 999999, tzinfo=timezone(timedelta(hours=9))
    )

    with_offset = parse_as_of("2026-12-24T09:30:00+09:00")
    assert with_offset == datetime(
        2026, 12, 24, 9, 30, tzinfo=timezone(timedelta(hours=9))
    )
    assert with_offset.utcoffset() == timedelta(hours=9)

    assert parse_as_of("2026-12-24T09:30:00") == datetime(2026, 12, 24, 9, 30, tzinfo=UTC)

    for bad in ("", "   ", "not-a-date", "2026-02-30"):
        with pytest.raises(ValueError):
            parse_as_of(bad)


def test_format_results_renders_fields_and_empty_case() -> None:
    chunk = RetrievedChunk(
        chunk_id=1,
        signal_id=2,
        source_doc_id="kr_company_1",
        source_name="SK하이닉스",
        title="HBM3E Update",
        broker="Mirae",
        source_url="https://example.test/report",
        published_at=datetime(2026, 12, 23, 20, 0, tzinfo=UTC),
        as_of_period="2026Q4",
        page_number=3,
        chunk_index=1,
        has_table=False,
        content="HBM3E supply\n  tightens across 2026 " + "x" * 500,
        us_tickers=["NVDA", "AMD"],
        dense_similarity=0.91,
        lexical_score=0.25,
        rrf_score=0.0333,
    )

    rendered = format_results([chunk])
    assert "[1]" in rendered
    assert "2026-12-24" in rendered
    assert "SK하이닉스" in rendered
    assert "tickers=NVDA,AMD" in rendered
    assert "kr_company_1" in rendered
    assert "page=3" in rendered
    assert "chunk=1" in rendered
    assert "rrf=0.0333" in rendered
    assert "dense=0.9100" in rendered
    assert "lexical=0.2500" in rendered
    assert "HBM3E supply tightens across 2026" in rendered
    assert "\n    " in rendered
    assert rendered.endswith("...")

    no_tickers = chunk.model_copy(update={"us_tickers": []})
    assert "tickers=-" in format_results([no_tickers])
    assert format_results([]) == "(no results)"


def test_run_query_rejects_blank_query_bad_top_k_and_wrong_dimensions() -> None:
    settings = Settings(_env_file=None)  # type: ignore[call-arg]

    def embed(_query: str) -> list[float]:
        return [0.0] * settings.embedding_dimensions

    with pytest.raises(ValueError):
        run_query("   ", settings=settings, database_url="postgresql://unused", embed_fn=embed)
    with pytest.raises(ValueError):
        run_query("HBM3E supply", top_k=0, settings=settings, database_url="postgresql://unused")

    def short_embed(_query: str) -> list[float]:
        return [0.0] * 8

    with pytest.raises(ValueError):
        run_query(
            "HBM3E supply",
            settings=settings,
            database_url="postgresql://unused",
            embed_fn=short_embed,
        )
