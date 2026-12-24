from __future__ import annotations

import json
import sys
from datetime import UTC, datetime

import psycopg
import pytest

from finance_pipeline.config import DEFAULT_ENTITY_LINKS_SEED_PATH
from finance_pipeline.domain import (
    AdrEntityLink,
    ImpactDirection,
    Market,
    ObservedAtPrecision,
    RevenueQuery,
    SignalKind,
    SignalQuery,
    SourceOrigin,
    YearMonth,
    load_entity_links_seed,
    parse_snapshot_payload,
    parse_tw_code,
    parse_us_ticker,
)
from finance_pipeline.store import SignalStore, query_main

pytestmark = pytest.mark.integration


def _row(
    *,
    report_date: str,
    period_ym: str,
    code: str = "2330",
    name: str = "台積電",
    revenue: str = "260000000",
    yoy: str = "35.2",
    ytd: str = "550000000",
    ytd_yoy: str = "28.4",
) -> dict[str, str]:
    return {
        "出表日期": report_date,
        "資料年月": period_ym,
        "公司代號": code,
        "公司名稱": name,
        "產業別": "半導體業",
        "營業收入-當月營收": revenue,
        "營業收入-上月營收": "290000000",
        "營業收入-去年當月營收": "192300000",
        "營業收入-上月比較增減(%)": "-10.34",
        "營業收入-去年同月增減(%)": yoy,
        "累計營業收入-當月累計營收": ytd,
        "累計營業收入-去年累計營收": "428300000",
        "累計營業收入-前期比較增減(%)": ytd_yoy,
        "備註": "-",
    }


def test_schema_seed_and_pit_restatement_lifecycle(clean_db: str) -> None:
    store = SignalStore(clean_db)
    store.ensure_schema()
    store.ensure_schema()

    links = load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH)
    synced = store.sync_entity_links(links)
    assert synced == len(links)
    assert store.sync_entity_links(links) == len(links)

    t1 = datetime(2026, 3, 10, 11, 0, tzinfo=UTC)
    t2 = datetime(2026, 3, 11, 11, 0, tzinfo=UTC)
    t3 = datetime(2026, 3, 15, 11, 0, tzinfo=UTC)

    # Day 1: Feb 2026 initial filing (plus one malformed row for quarantine)
    snap1 = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [
                _row(report_date="1150310", period_ym="11502", revenue="260000000", ytd_yoy="28.4"),
                _row(report_date="BADDATE", period_ym="11502", code="9999"),
            ]
        ).encode("utf-8"),
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=t1,
    )
    res1 = store.ingest_snapshot(snap1)
    assert res1.snapshot_skipped is False
    assert res1.rows_inserted == 1
    assert res1.rows_quarantined == 1
    # Feb emits 2 signals: standalone monthly_revenue + lny_combined_jan_feb
    assert res1.signals_emitted == 2

    # Exact duplicate payload re-fetch => skipped no-op
    res1_dup = store.ingest_snapshot(snap1)
    assert res1_dup.snapshot_skipped is True
    assert res1_dup.rows_inserted == 0

    # Day 2: TWSE bumps 出表日期 only, numbers unchanged => zero new revision!
    snap2 = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [_row(report_date="1150311", period_ym="11502", revenue="260000000", ytd_yoy="28.4")]
        ).encode("utf-8"),
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=t2,
    )
    res2 = store.ingest_snapshot(snap2)
    assert res2.snapshot_skipped is False
    assert res2.rows_inserted == 0
    assert res2.rows_unchanged == 1

    # Day 5: Restatement (revenue revised to 265,000,000, ytd_yoy revised to 30.1%)
    snap3 = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [_row(report_date="1150315", period_ym="11502", revenue="265000000", ytd_yoy="30.1")]
        ).encode("utf-8"),
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=t3,
    )
    res3 = store.ingest_snapshot(snap3)
    assert res3.rows_inserted == 1
    assert res3.signals_emitted == 2

    # Point-in-Time check before restatement sees 260,000,000; after sees 265,000,000
    before = store.get_revenue(
        RevenueQuery(
            as_of=datetime(2026, 3, 12, 0, 0, tzinfo=UTC),
            company_codes=(parse_tw_code("2330"),),
        )
    )
    after = store.get_revenue(
        RevenueQuery(
            as_of=datetime(2026, 3, 16, 0, 0, tzinfo=UTC),
            company_codes=(parse_tw_code("2330"),),
        )
    )
    history = store.get_revenue(
        RevenueQuery(
            company_codes=(parse_tw_code("2330"),),
            period_start=YearMonth(2026, 2),
            period_end=YearMonth(2026, 2),
            include_history=True,
        )
    )
    assert len(before) == 1 and before[0].revenue.revenue_k == 260_000_000
    assert len(after) == 1 and after[0].revenue.revenue_k == 265_000_000
    assert [r.revision_no for r in history] == [1, 2]
    assert history[1].prior_revision_revenue_k == 260_000_000

    # Signal query defaults: exclude_lny_distorted=True & dedupe_revisions=True
    clean_signals = store.get_signals(
        SignalQuery(
            us_tickers=(parse_us_ticker("NVDA"),),
            as_of=datetime(2026, 3, 16, 0, 0, tzinfo=UTC),
        )
    )
    assert len(clean_signals) == 1
    assert clean_signals[0].signal.report_type is SignalKind.LNY_COMBINED_JAN_FEB
    assert clean_signals[0].links[0].impact_direction is ImpactDirection.POSITIVE
    assert clean_signals[0].signal.payload["revenue_k"] == 265_000_000

    # Out-of-order historical backfill for an earlier period works cleanly without touching live rows
    backfill = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [_row(report_date="1150210", period_ym="11501", revenue="290000000", yoy="40.0")]
        ).encode("utf-8"),
        source_url="backfill://local",
        observed_at=datetime(2026, 2, 10, 15, 59, 59, tzinfo=UTC),
        source_origin=SourceOrigin.HISTORICAL_BACKFILL,
        observed_at_precision=ObservedAtPrecision.ESTIMATED_FILING_DEADLINE,
    )
    bf_res = store.ingest_snapshot(backfill)
    assert bf_res.rows_inserted == 1

    # Verify quarantine row recorded with source_market='TW' and market='TWSE'
    with psycopg.connect(clean_db, prepare_threshold=None) as conn, conn.cursor() as cur:
        cur.execute("SELECT source_market, market FROM signal_quarantine;")
        assert cur.fetchall() == [("TW", "TWSE")]


def test_query_cli_end_to_end(
    clean_db: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = SignalStore(clean_db)
    store.sync_entity_links(load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH))
    snap = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [_row(report_date="1150410", period_ym="11503", revenue="280000000", yoy="22.5")]
        ).encode("utf-8"),
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=datetime(2026, 4, 10, 11, 0, tzinfo=UTC),
    )
    store.ingest_snapshot(snap)

    monkeypatch.setenv("DATABASE_URL", clean_db)
    monkeypatch.setattr(
        sys,
        "argv",
        ["tw-query", "--us-ticker", "TSM", "--as-of", "2026-04-10", "--json"],
    )
    query_main()
    output = json.loads(capsys.readouterr().out)
    assert len(output) == 1
    assert output[0]["source_ticker"] == "2330"
    assert output[0]["links"][0]["us_ticker"] == "TSM"
    assert output[0]["links"][0]["impact_direction"] == "positive"


def test_sync_entity_links_repoints_active_adr_link(clean_db: str) -> None:
    store = SignalStore(clean_db)
    store.ensure_schema()
    seed = load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH)
    store.sync_entity_links(seed)

    repointed = tuple(
        AdrEntityLink(
            tw_code=link.tw_code,
            tw_name=link.tw_name,
            us_ticker=parse_us_ticker("TSMC"),
            relationship="1:1 US ADR (repointed)",
            adr_exchange="NYSE",
            adr_ratio="1:5",
        )
        if isinstance(link, AdrEntityLink) and str(link.tw_code) == "2330"
        else link
        for link in seed
    )
    assert store.sync_entity_links(repointed) == len(repointed)

    with psycopg.connect(clean_db, prepare_threshold=None) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT us_ticker, active FROM tw_us_entity_links
            WHERE tw_code = '2330' AND link_kind = 'adr_1to1'
            ORDER BY us_ticker;
            """
        )
        assert cur.fetchall() == [("TSM", False), ("TSMC", True)]


def test_prior_jan_signal_content_is_immutable_across_backfill_and_relink(clean_db: str) -> None:
    store = SignalStore(clean_db)
    store.ensure_schema()
    store.sync_entity_links(load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH))

    live = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [_row(report_date="1150210", period_ym="11501", revenue="290000000", yoy="40.0")]
        ).encode("utf-8"),
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=datetime(2026, 2, 10, 11, 0, tzinfo=UTC),
    )
    store.ingest_snapshot(live)

    select_sql = """
        SELECT source_doc_id, title, english_summary, tags, payload, updated_at
        FROM cross_market_signals
        WHERE source_ticker = '2330' AND as_of_period = '2026-01'
    """
    with psycopg.connect(clean_db, prepare_threshold=None) as conn, conn.cursor() as cur:
        cur.execute(select_sql)
        before = cur.fetchall()
    assert len(before) == 1
    assert before[0][4]["revision_no"] == 1
    assert "lny_distorted" in before[0][3]
    assert "monthly_revenue" in before[0][3]

    backfill = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps(
            [_row(report_date="1150209", period_ym="11501", revenue="285000000", yoy="38.0")]
        ).encode("utf-8"),
        source_url="backfill://local",
        observed_at=datetime(2026, 2, 9, 8, 0, tzinfo=UTC),
        source_origin=SourceOrigin.HISTORICAL_BACKFILL,
        observed_at_precision=ObservedAtPrecision.ESTIMATED_FILING_DEADLINE,
    )
    store.ingest_snapshot(backfill)
    store.relink_signals()

    with psycopg.connect(clean_db, prepare_threshold=None) as conn, conn.cursor() as cur:
        cur.execute(select_sql + " ORDER BY published_at;")
        rows = cur.fetchall()
    assert len(rows) == 2
    assert rows[1] == before[0]
