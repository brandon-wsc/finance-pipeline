from __future__ import annotations

from finance_pipeline.db.retrieval import build_hybrid_retrieval_sql, build_lexical_tsquery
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
