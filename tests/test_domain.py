from __future__ import annotations

import json
from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from finance_pipeline.domain import (
    AdrEntityLink,
    CrossMarketSignal,
    ImpactDirection,
    LinkKind,
    Market,
    ObservedAtPrecision,
    Polarity,
    RevenueRevision,
    SignalKind,
    SignalPolicy,
    SourceFetchError,
    SourceOrigin,
    SupplyChainEntityLink,
    TwCode,
    UsTicker,
    YearMonth,
    build_signals_for_revenue,
    compute_impact_direction,
    parse_roc_date,
    parse_snapshot_payload,
    parse_tw_code,
    parse_us_ticker,
)


def _sample_row(
    *,
    report_date: str = "1150310",
    period_ym: str = "11502",
    code: str = "2330",
    name: str = "台積電",
    revenue: str = "260000000",
    yoy: str = "35.2",
    ytd: str = "550000000",
    ytd_yoy: str = "28.4",
    remarks: str = "-",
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
        "備註": remarks,
    }


def test_roc_date_and_period_parsing() -> None:
    assert YearMonth.from_roc("11511") == YearMonth(2026, 11)
    assert YearMonth.from_roc("9901") == YearMonth(2010, 1)
    assert parse_roc_date("1151210") == date(2026, 12, 10)
    assert parse_roc_date("990228") == date(2010, 2, 28)

    with pytest.raises(ValueError):
        YearMonth.from_roc("11513")
    with pytest.raises(ValueError):
        parse_roc_date("1150230")


def test_parse_snapshot_content_hash_ignores_report_date_and_quarantines_bad_rows() -> None:
    obs_t1 = datetime(2026, 3, 10, 11, 0, tzinfo=UTC)
    obs_t2 = datetime(2026, 3, 11, 11, 0, tzinfo=UTC)

    payload_day1 = json.dumps(
        [
            _sample_row(report_date="1150310", revenue="260,000,000", remarks="-"),
            _sample_row(report_date="BADDATE", code="9999"),
        ]
    ).encode("utf-8")
    payload_day2 = json.dumps(
        [_sample_row(report_date="1150311", revenue="260000000", remarks="")]
    ).encode("utf-8")

    res1 = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=payload_day1,
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=obs_t1,
    )
    res2 = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=payload_day2,
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=obs_t2,
    )

    assert len(res1.records) == 1
    assert len(res1.quarantined) == 1
    assert res1.quarantined[0].market is Market.TWSE
    assert res1.records[0].revenue_k == 260_000_000
    assert res1.records[0].remarks is None
    assert res1.records[0].content_sha256 == res2.records[0].content_sha256


def test_parse_snapshot_rejects_empty_or_non_array() -> None:
    now = datetime(2026, 3, 10, 11, 0, tzinfo=UTC)
    for bad in (b"[]", b"{}", b"not-json"):
        with pytest.raises(SourceFetchError):
            parse_snapshot_payload(
                market=Market.TPEX,
                raw_bytes=bad,
                source_url="https://example.test/tpex",
                observed_at=now,
            )


def test_signal_policy_deadband_and_polarity_matrix() -> None:
    policy = SignalPolicy(yoy_neutral_deadband_pct=Decimal("2.0"))

    # Inside +/- 2.0% deadband => NEUTRAL regardless of polarity
    for pct in (Decimal("0"), Decimal("1.99"), Decimal("2.0"), Decimal("-2.0")):
        assert (
            compute_impact_direction(pct, Polarity.POSITIVE_READTHROUGH, policy)
            is ImpactDirection.NEUTRAL
        )
        assert (
            compute_impact_direction(pct, Polarity.INVERSE_READTHROUGH, policy)
            is ImpactDirection.NEUTRAL
        )
        assert (
            compute_impact_direction(pct, Polarity.MIXED_READTHROUGH, policy)
            is ImpactDirection.NEUTRAL
        )

    # Beyond deadband
    assert (
        compute_impact_direction(Decimal("2.01"), Polarity.POSITIVE_READTHROUGH, policy)
        is ImpactDirection.POSITIVE
    )
    assert (
        compute_impact_direction(Decimal("-2.01"), Polarity.POSITIVE_READTHROUGH, policy)
        is ImpactDirection.NEGATIVE
    )
    assert (
        compute_impact_direction(Decimal("5.0"), Polarity.INVERSE_READTHROUGH, policy)
        is ImpactDirection.NEGATIVE
    )
    assert (
        compute_impact_direction(Decimal("-5.0"), Polarity.INVERSE_READTHROUGH, policy)
        is ImpactDirection.POSITIVE
    )
    assert (
        compute_impact_direction(Decimal("10.0"), Polarity.MIXED_READTHROUGH, policy)
        is ImpactDirection.MIXED
    )
    assert (
        compute_impact_direction(None, Polarity.POSITIVE_READTHROUGH, policy)
        is ImpactDirection.NEUTRAL
    )


def test_lny_denoising_for_jan_feb_and_mar() -> None:
    obs = datetime(2026, 3, 10, 11, 0, tzinfo=UTC)
    links = (
        AdrEntityLink(
            id=1,
            tw_code=parse_tw_code("2330"),
            tw_name="台積電",
            us_ticker=parse_us_ticker("TSM"),
            relationship="1:1 ADR",
            adr_exchange="NYSE",
            adr_ratio="1:5",
        ),
        SupplyChainEntityLink(
            id=2,
            tw_code=parse_tw_code("2330"),
            tw_name="台積電",
            us_ticker=parse_us_ticker("NVDA"),
            link_kind=LinkKind.CUSTOMER,
            polarity=Polarity.POSITIVE_READTHROUGH,
            confidence=0.92,
            relationship="Foundry partner",
        ),
    )

    # January: standalone only, tagged lny_distorted, forced NEUTRAL despite +40% YoY
    jan_parsed = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps([_sample_row(period_ym="11501", yoy="40.0")]).encode("utf-8"),
        source_url="https://example.test",
        observed_at=datetime(2026, 2, 10, 11, 0, tzinfo=UTC),
    )
    jan_rev = RevenueRevision(
        id=10,
        snapshot_id=1,
        revenue=jan_parsed.records[0],
        superseded_at=None,
        is_current=True,
        revision_no=1,
        prior_revision_revenue_k=None,
    )
    jan_bundles = build_signals_for_revenue(jan_rev, links, "https://example.test")
    assert len(jan_bundles) == 1
    assert jan_bundles[0].signal.report_type is SignalKind.MONTHLY_REVENUE
    assert "lny_distorted" in jan_bundles[0].signal.tags
    assert all(link.impact_direction is ImpactDirection.NEUTRAL for link in jan_bundles[0].links)

    # February: emits BOTH distorted standalone (NEUTRAL) AND clean Jan+Feb combined (POSITIVE)
    feb_parsed = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=json.dumps([_sample_row(period_ym="11502", yoy="-15.0", ytd_yoy="28.4")]).encode(
            "utf-8"
        ),
        source_url="https://example.test",
        observed_at=obs,
    )
    feb_rev = RevenueRevision(
        id=11,
        snapshot_id=2,
        revenue=feb_parsed.records[0],
        superseded_at=None,
        is_current=True,
        revision_no=1,
        prior_revision_revenue_k=None,
    )
    feb_bundles = build_signals_for_revenue(feb_rev, links, "https://example.test")
    assert len(feb_bundles) == 2
    standalone, combined = feb_bundles
    assert standalone.signal.report_type is SignalKind.MONTHLY_REVENUE
    assert "lny_distorted" in standalone.signal.tags
    assert all(link.impact_direction is ImpactDirection.NEUTRAL for link in standalone.links)

    assert combined.signal.report_type is SignalKind.LNY_COMBINED_JAN_FEB
    assert "lny_combined_clean" in combined.signal.tags
    assert combined.signal.published_at == obs
    assert all(link.impact_direction is ImpactDirection.POSITIVE for link in combined.links)

    # Unmapped issuer emits no signals
    assert build_signals_for_revenue(feb_rev, (), "https://example.test") == ()


def test_cross_market_signal_rejects_non_feb_lny_combined_and_naive_datetime() -> None:
    with pytest.raises(ValueError, match="month 02"):
        CrossMarketSignal(
            source_doc_id="doc1",
            revenue_row_id=1,
            report_type=SignalKind.LNY_COMBINED_JAN_FEB,
            source_ticker=TwCode("2330"),
            source_name="台積電",
            title="Bad",
            source_url="https://example.test",
            published_at=datetime(2026, 4, 10, tzinfo=UTC),
            as_of_period=YearMonth(2026, 3),
            english_summary="Bad",
            tags=(),
            payload={},
        )

    with pytest.raises(ValueError, match="timezone-aware"):
        CrossMarketSignal(
            source_doc_id="doc2",
            revenue_row_id=1,
            report_type=SignalKind.MONTHLY_REVENUE,
            source_ticker=TwCode("2330"),
            source_name="台積電",
            title="Naive",
            source_url="https://example.test",
            published_at=datetime(2026, 4, 10),
            as_of_period=YearMonth(2026, 3),
            english_summary="Naive",
            tags=(),
            payload={},
        )
    assert SourceOrigin.LIVE_OPENAPI.value == "live_openapi"
    assert ObservedAtPrecision.EXACT.value == "exact"
    assert UsTicker("TSM") == "TSM"
