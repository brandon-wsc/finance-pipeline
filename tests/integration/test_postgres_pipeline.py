from __future__ import annotations

import json
import sys
from collections.abc import Sequence
from datetime import UTC, datetime

import pytest

from finance_pipeline.config import Settings
from finance_pipeline.db import retrieval
from finance_pipeline.db.connection import ensure_schema, get_connection
from finance_pipeline.db.retrieval import run_query
from finance_pipeline.db.seed import seed_kr_us_adr_map
from finance_pipeline.models import (
    ExtractedReportPayload,
    ExtractedSignal,
    ReportListing,
    SignalChunk,
    USLinkCandidate,
)
from finance_pipeline.tasks.naver_fetcher import build_doc_id
from finance_pipeline.tasks.upsert_signals import (
    get_existing_doc_ids,
    record_quarantine,
    upsert_signals,
)

pytestmark = pytest.mark.integration

DIMENSIONS = 1536


def _unit_vector(index: int) -> list[float]:
    return [1.0 if i == index else 0.0 for i in range(DIMENSIONS)]


def _listing(
    *,
    nid: str,
    krx_code: str | None,
    published_at: datetime,
) -> ReportListing:
    doc_id = build_doc_id("company", nid)
    return ReportListing(
        report_type="company",
        nid=nid,
        doc_id=doc_id,
        krx_code=krx_code,
        subject_name="Fictional Co",
        title=f"Report {doc_id}",
        broker="TestBroker",
        published_date=published_at.date().isoformat(),
        published_at=published_at,
        detail_url=f"https://example.test/{doc_id}",
    )


def _seed_signal(
    db_url: str,
    *,
    nid: str,
    us_ticker: str,
    published_at: datetime,
    chunks: Sequence[tuple[int, int, str, list[float]]],
) -> None:
    signal = ExtractedSignal(
        listing=_listing(nid=nid, krx_code=None, published_at=published_at),
        extracted=ExtractedReportPayload(
            broker="TestBroker",
            english_summary="Fictional summary.",
            us_links=[
                USLinkCandidate(
                    us_ticker=us_ticker,
                    mapping_type="explicit",
                    confidence=0.9,
                    impact_direction="positive",
                    relationship="test link",
                    evidence_quote="test evidence",
                )
            ],
        ),
        chunks=[
            SignalChunk(
                page_number=page_number,
                chunk_index=chunk_index,
                content=content,
                embedding=embedding,
            )
            for page_number, chunk_index, content, embedding in chunks
        ],
    )
    upsert_signals.fn(signals=[signal], database_url=db_url)


def _seed_retrieval_fixtures(db_url: str) -> tuple[list[float], list[float]]:
    e0 = _unit_vector(0)
    e1 = _unit_vector(1)
    _seed_signal(
        db_url,
        nid="a",
        us_ticker="NVDA",
        published_at=datetime(2026, 12, 20, tzinfo=UTC),
        chunks=[
            (1, 0, "HBM3E supply expands through 2026.", e0),
            (2, 1, "Foundry capacity remains tight.", e1),
        ],
    )
    _seed_signal(
        db_url,
        nid="b",
        us_ticker="AMD",
        published_at=datetime(2026, 12, 23, tzinfo=UTC),
        chunks=[
            (1, 0, "Accelerator customer risk rises.", e0),
        ],
    )
    return e0, e1


def test_schema_and_seed_idempotent(clean_db: str) -> None:
    ensure_schema(clean_db)
    ensure_schema(clean_db)
    first_count = seed_kr_us_adr_map.fn(database_url=clean_db)
    second_count = seed_kr_us_adr_map.fn(database_url=clean_db)

    assert first_count == 8
    assert second_count == 8
    with get_connection(clean_db) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM kr_us_adr_map")
        row = cur.fetchone()
    assert row is not None
    assert row[0] == 8


def test_upsert_idempotency_and_link_merge(clean_db: str) -> None:
    assert seed_kr_us_adr_map.fn(database_url=clean_db) == 8
    listing = _listing(
        nid="777",
        krx_code="105560",
        published_at=datetime(2026, 12, 24, tzinfo=UTC),
    )
    signal = ExtractedSignal(
        listing=listing,
        extracted=ExtractedReportPayload(
            broker="TestBroker",
            rating="Buy",
            english_summary="Fictional summary.",
            us_links=[
                USLinkCandidate(
                    us_ticker="NVDA",
                    mapping_type="supply_chain_prior",
                    confidence=0.8,
                ),
                USLinkCandidate(
                    us_ticker="KB",
                    mapping_type="explicit",
                    confidence=0.6,
                ),
            ],
        ),
        chunks=[
            SignalChunk(
                page_number=1,
                chunk_index=0,
                content="Chunk zero content.",
                embedding=_unit_vector(0),
            ),
            SignalChunk(
                page_number=2,
                chunk_index=1,
                content="Chunk one content.",
                embedding=_unit_vector(1),
            ),
        ],
    )

    record_quarantine(clean_db, listing, "stale failure")
    assert get_existing_doc_ids(clean_db, [listing.doc_id]) == {listing.doc_id}

    first = upsert_signals.fn(signals=[signal], database_url=clean_db)
    second = upsert_signals.fn(signals=[signal], database_url=clean_db)

    assert first.signal_ids == second.signal_ids
    assert len(second.signal_ids) == 1
    with get_connection(clean_db) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM cross_market_signals")
        signal_row = cur.fetchone()
        assert signal_row is not None
        assert signal_row[0] == 1

        cur.execute("SELECT us_ticker, mapping_type FROM signal_us_links ORDER BY us_ticker")
        links = cur.fetchall()
        assert links == [("KB", "adr_1to1"), ("NVDA", "supply_chain_prior")]

        cur.execute("SELECT COUNT(*) FROM signal_chunks")
        chunk_row = cur.fetchone()
        assert chunk_row is not None
        assert chunk_row[0] == 2

        cur.execute(
            "SELECT COUNT(*) FROM signal_quarantine WHERE source_doc_id = %s",
            (listing.doc_id,),
        )
        quarantine_row = cur.fetchone()
        assert quarantine_row is not None
        assert quarantine_row[0] == 0

    assert get_existing_doc_ids(clean_db, [listing.doc_id]) == {listing.doc_id}


def test_hybrid_retrieval_filters_and_ranking(clean_db: str) -> None:
    e0, _e1 = _seed_retrieval_fixtures(clean_db)
    settings = Settings(_env_file=None)  # type: ignore[call-arg]

    def embed_e0(_query: str) -> list[float]:
        return e0

    unfiltered = run_query(
        "HBM3E supply",
        settings=settings,
        database_url=clean_db,
        embed_fn=embed_e0,
    )
    by_key = {(result.source_doc_id, result.chunk_index): result for result in unfiltered}
    assert ("kr_company_a", 0) in by_key
    assert ("kr_company_a", 1) in by_key
    assert ("kr_company_b", 0) in by_key
    assert by_key[("kr_company_a", 0)].rrf_score > 0
    assert by_key[("kr_company_b", 0)].rrf_score > 0
    assert (
        by_key[("kr_company_a", 0)].dense_similarity
        > by_key[("kr_company_a", 1)].dense_similarity
    )

    nvda_results = run_query(
        "HBM3E supply",
        settings=settings,
        database_url=clean_db,
        us_ticker="NVDA",
        embed_fn=embed_e0,
    )
    assert {result.source_doc_id for result in nvda_results} == {"kr_company_a"}
    assert {result.chunk_index for result in nvda_results} == {0, 1}

    as_of_results = run_query(
        "HBM3E supply",
        settings=settings,
        database_url=clean_db,
        as_of=datetime(2026, 12, 21, tzinfo=UTC),
        embed_fn=embed_e0,
    )
    assert {result.source_doc_id for result in as_of_results} == {"kr_company_a"}

    boundary_results = run_query(
        "HBM3E supply",
        settings=settings,
        database_url=clean_db,
        as_of=datetime(2026, 12, 20, tzinfo=UTC),
        embed_fn=embed_e0,
    )
    assert {result.source_doc_id for result in boundary_results} == {"kr_company_a"}

    lexical_results = run_query(
        "foundry",
        settings=settings,
        database_url=clean_db,
        embed_fn=embed_e0,
    )
    lexical_hits = {
        result.chunk_index
        for result in lexical_results
        if result.source_doc_id == "kr_company_a" and result.lexical_score > 0
    }
    assert 1 in lexical_hits

    top_one = run_query(
        "HBM3E supply",
        settings=settings,
        database_url=clean_db,
        top_k=1,
        embed_fn=embed_e0,
    )
    assert len(top_one) == 1


def test_cli_end_to_end_against_postgres(
    clean_db: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    e0, _e1 = _seed_retrieval_fixtures(clean_db)

    def fake_embed_texts(_texts: Sequence[str], _settings: Settings) -> list[list[float]]:
        return [e0]

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "kr-query",
            "HBM3E supply",
            "--us-ticker",
            "NVDA",
            "--as-of",
            "2026-12-20",
            "--json",
            "--top-k",
            "1",
        ],
    )
    monkeypatch.setattr(retrieval, "embed_texts", fake_embed_texts)
    monkeypatch.setenv("DATABASE_URL", clean_db)

    retrieval.main()

    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    assert payload[0]["source_doc_id"] == "kr_company_a"
