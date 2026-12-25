from __future__ import annotations

import hashlib
import json
import logging
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from typing import Any, Literal, NewType
from zoneinfo import ZoneInfo

from finance_pipeline.config import DEFAULT_SEC_CORE_FORMS
from finance_pipeline.domain import (
    ImpactDirection,
    Sha256Hex,
    SignalView,
    TwCode,
    UsTicker,
    parse_us_ticker,
)

logger = logging.getLogger(__name__)
AccessionNumber = NewType("AccessionNumber", str)

_US_EASTERN = ZoneInfo("America/New_York")
_US_MARKET_CLOSE_ET = time(16, 0, 0)
_PCT_QUANT = Decimal("0.0001")
_PRICE_QUANT = Decimal("0.0001")

# Private Alpaca & Finnhub wire keys — never leaked outside us_domain.py
_ALPACA_BARS_KEY = "bars"
_ALPACA_NEXT_TOKEN_KEY = "next_page_token"
_FINNHUB_METRIC_KEY = "metric"


class UniverseGroup(StrEnum):
    TW_ADR = "tw_adr"
    US_SUPPLY_CHAIN = "us_supply_chain"


class UsDataSource(StrEnum):
    ALPACA_BARS = "alpaca_bars"
    FINNHUB_PROFILE = "finnhub_profile"
    FINNHUB_METRICS = "finnhub_metrics"
    FINNHUB_FILINGS = "finnhub_filings"


class UsSourceFetchError(RuntimeError):
    """Raised when an Alpaca or Finnhub HTTP fetch fails after exhausting retries."""

    def __init__(self, source: UsDataSource, target: str, detail: str) -> None:
        self.source = source
        self.target = target
        self.detail = detail
        super().__init__(f"{source.value} fetch failed for {target}: {detail}")


class UsSystemicIngestionError(RuntimeError):
    """Raised after healthy US writes flush so Prefect Cloud marks the run Failed."""

    def __init__(self, failures: Sequence[str], summary: UsIngestionSummary) -> None:
        self.failures = tuple(failures)
        self.summary = summary
        super().__init__(
            f"Systemic US ingestion failure ({len(self.failures)}): {'; '.join(self.failures)}"
        )


def _require_tz_aware(dt: datetime, label: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware")


def _sha256_canonical(payload: Mapping[str, Any]) -> Sha256Hex:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode(
        "utf-8"
    )
    return Sha256Hex(hashlib.sha256(encoded).hexdigest())


def _parse_decimal(raw: Any, *, quant: Decimal | None = None) -> Decimal | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, float) and (math.isnan(raw) or math.isinf(raw)):
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        value = Decimal(text)
    except InvalidOperation:
        return None
    if not value.is_finite():
        return None
    return value.quantize(quant) if quant is not None else value


def _parse_int(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float) and (math.isnan(raw) or math.isinf(raw)):
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _parse_iso_date(raw: Any) -> date | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if len(text) < 10:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _parse_et_timestamp_to_utc(raw: Any, fallback_date: date) -> datetime:
    """Convert Finnhub US Eastern timestamp string ('YYYY-MM-DD HH:MM:SS' or ISO) to UTC."""
    if raw is not None:
        text = str(raw).strip()
        if text:
            normalized = text.replace("Z", "+00:00")
            try:
                parsed = datetime.fromisoformat(normalized)
            except ValueError:
                parsed = None
            if parsed is not None:
                if parsed.tzinfo is None:
                    return parsed.replace(tzinfo=_US_EASTERN).astimezone(UTC)
                return parsed.astimezone(UTC)
    return datetime.combine(fallback_date, _US_MARKET_CLOSE_ET, tzinfo=_US_EASTERN).astimezone(UTC)


def parse_us_tickers(raw_tickers: Sequence[str]) -> tuple[UsTicker, ...]:
    """Validate and deduplicate US tickers while preserving order."""
    seen: set[UsTicker] = set()
    result: list[UsTicker] = []
    for raw in raw_tickers:
        ticker = parse_us_ticker(raw)
        if ticker not in seen:
            seen.add(ticker)
            result.append(ticker)
    return tuple(result)


def effective_us_trade_date(as_of: datetime) -> date:
    """Return the latest US EOD trade_date knowable at `as_of` (16:00 America/New_York cutoff)."""
    _require_tz_aware(as_of, "as_of")
    as_of_et = as_of.astimezone(_US_EASTERN)
    if as_of_et.time() < _US_MARKET_CLOSE_ET:
        return as_of_et.date() - timedelta(days=1)
    return as_of_et.date()


@dataclass(frozen=True, slots=True)
class UsApiCredentials:
    """Validated at UsMarketPipeline boundary; not required by TW flows or MCP."""

    alpaca_api_key: str
    alpaca_api_secret: str
    finnhub_api_key: str

    def __post_init__(self) -> None:
        missing: list[str] = []
        if not self.alpaca_api_key.strip():
            missing.append("ALPACA_API_KEY")
        if not self.alpaca_api_secret.strip():
            missing.append("ALPACA_API_SECRET")
        if not self.finnhub_api_key.strip():
            missing.append("FINNHUB_API_KEY")
        if missing:
            raise ValueError(f"Missing required US market API credentials: {', '.join(missing)}")


@dataclass(frozen=True, slots=True)
class TrackedUsEquity:
    """Row from v_us_tracked_universe derived dynamically from active tw_us_entity_links."""

    us_ticker: UsTicker
    universe_group: UniverseGroup
    linked_tw_codes: tuple[TwCode, ...]
    linked_tw_count: int
    adr_tw_code: TwCode | None = None
    adr_tw_name: str | None = None
    adr_exchange: str | None = None
    adr_ratio: str | None = None


@dataclass(frozen=True, slots=True)
class UsDailyBar:
    """Split-adjusted EOD US equity bar in USD."""

    us_ticker: UsTicker
    trade_date: date
    open_usd: Decimal
    high_usd: Decimal
    low_usd: Decimal
    close_usd: Decimal
    volume: int
    vwap_usd: Decimal | None
    trade_count: int | None
    observed_at: datetime
    content_sha256: Sha256Hex
    currency: Literal["USD"] = "USD"
    feed: Literal["iex", "sip"] = "sip"
    adjustment: Literal["raw", "split", "dividend", "all"] = "split"

    def __post_init__(self) -> None:
        _require_tz_aware(self.observed_at, "observed_at")
        if self.open_usd <= 0 or self.low_usd <= 0 or self.close_usd <= 0:
            raise ValueError(f"OHLC prices must be positive for {self.us_ticker} {self.trade_date}")
        if (
            self.high_usd < self.open_usd
            or self.high_usd < self.close_usd
            or self.high_usd < self.low_usd
        ):
            raise ValueError(f"high_usd invariant violated for {self.us_ticker} {self.trade_date}")
        if self.low_usd > self.open_usd or self.low_usd > self.close_usd:
            raise ValueError(f"low_usd invariant violated for {self.us_ticker} {self.trade_date}")
        if self.volume < 0:
            raise ValueError(f"volume must be >= 0 for {self.us_ticker} {self.trade_date}")


def parse_iso_currency(raw: object) -> str:
    """Validate and normalize a 3-letter uppercase ISO 4217 currency code."""
    if not isinstance(raw, str):
        raise ValueError(f"Invalid ISO currency: {raw!r}")
    code = raw.strip().upper()
    if len(code) != 3 or not code.isascii() or not code.isalpha():
        raise ValueError(f"Invalid ISO currency: {raw!r}")
    return code


def parse_finnhub_profile_currency(payload: Mapping[str, Any]) -> str | None:
    """Extract and validate reporting currency from Finnhub /stock/profile2 payload."""
    raw = payload.get("currency")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        return parse_iso_currency(raw)
    except ValueError:
        return None


@dataclass(frozen=True, slots=True)
class UsFundamentalsSnapshot:
    """Append-only Point-in-Time Finnhub valuation/fundamentals snapshot.

    Monetary fields (`market_cap_m`, `eps_ttm`, `week52_high`, `week52_low`) are
    denominated in `currency` (the issuer's Finnhub reporting currency from
    `/stock/profile2`, e.g. `USD`, `TWD`, `EUR`).
    """

    us_ticker: UsTicker
    observed_at: datetime
    market_cap_m: Decimal | None
    pe_ttm: Decimal | None
    eps_ttm: Decimal | None
    week52_high: Decimal | None
    week52_low: Decimal | None
    week52_high_date: date | None
    week52_low_date: date | None
    revenue_growth_ttm_yoy_pct: Decimal | None
    gross_margin_ttm_pct: Decimal | None
    operating_margin_ttm_pct: Decimal | None
    roe_ttm_pct: Decimal | None
    beta: Decimal | None
    dividend_yield_annual_pct: Decimal | None
    content_sha256: Sha256Hex
    raw_metrics: dict[str, Any] = field(default_factory=dict)
    currency: str = "USD"
    source: Literal["finnhub"] = "finnhub"

    def __post_init__(self) -> None:
        _require_tz_aware(self.observed_at, "observed_at")
        if parse_iso_currency(self.currency) != self.currency:
            raise ValueError(f"currency must be normalized uppercase ISO 4217: {self.currency!r}")


@dataclass(frozen=True, slots=True)
class UsSecFiling:
    """SEC EDGAR filing metadata from Finnhub /stock/filings."""

    us_ticker: UsTicker
    access_number: AccessionNumber
    cik: str
    form: str
    filed_date: date
    accepted_at: datetime
    report_url: str
    filing_url: str
    observed_at: datetime
    source: Literal["finnhub"] = "finnhub"

    def __post_init__(self) -> None:
        _require_tz_aware(self.accepted_at, "accepted_at")
        _require_tz_aware(self.observed_at, "observed_at")
        if not str(self.access_number).strip():
            raise ValueError("access_number must be non-empty")
        if not self.form.strip():
            raise ValueError("form must be non-empty")


@dataclass(frozen=True, slots=True)
class BarUpsertResult:
    bars_upserted: int
    bars_unchanged: int


@dataclass(frozen=True, slots=True)
class UsIngestionSummary:
    universe_size: int
    bars_upserted: int
    bars_unchanged: int
    fundamentals_inserted: int
    fundamentals_unchanged: int
    filings_upserted: int
    failures: tuple[str, ...] = ()
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))


# --- Pure Cross-Market Analytical DTOs (Used by PR 2 MCP Service) ---


@dataclass(frozen=True, slots=True)
class TrailingReturns:
    latest_trade_date: date | None
    latest_close_usd: Decimal | None
    ret_1d_pct: Decimal | None
    ret_5d_pct: Decimal | None
    ret_20d_pct: Decimal | None
    ret_60d_pct: Decimal | None
    drawdown_from_52w_high_pct: Decimal | None


@dataclass(frozen=True, slots=True)
class SignalConsensus:
    positive_count: int
    negative_count: int
    neutral_count: int
    mixed_count: int
    confidence_weighted_score: Decimal | None
    consensus_direction: ImpactDirection


@dataclass(frozen=True, slots=True)
class RevenueEventReaction:
    signal_id: int
    source_ticker: TwCode
    source_name: str
    as_of_period: str
    report_type: str
    published_at: datetime
    impact_direction: ImpactDirection
    tw_yoy_pct: Decimal | None
    prior_close_date: date | None
    prior_close_usd: Decimal | None
    t0_trade_date: date | None
    ret_t0_pct: Decimal | None
    ret_t1_pct: Decimal | None
    ret_t5_pct: Decimal | None
    ret_t20_pct: Decimal | None


@dataclass(frozen=True, slots=True)
class EventReactionSummary:
    event_count: int
    avg_ret_t5_on_positive_pct: Decimal | None
    avg_ret_t5_on_negative_pct: Decimal | None
    hit_rate_t5: Decimal | None


@dataclass(frozen=True, slots=True)
class EventReactionStudy:
    us_ticker: UsTicker
    as_of: datetime | None
    events: tuple[RevenueEventReaction, ...]
    summary: EventReactionSummary


# --- Pure Wire Parsers ---


def _parse_single_alpaca_bar(
    ticker: UsTicker,
    raw_bar: Mapping[str, Any],
    *,
    observed_at: datetime,
    feed: Literal["iex", "sip"],
    adjustment: Literal["raw", "split", "dividend", "all"],
) -> UsDailyBar | None:
    trade_date = _parse_iso_date(raw_bar.get("t"))
    open_usd = _parse_decimal(raw_bar.get("o"), quant=_PRICE_QUANT)
    high_usd = _parse_decimal(raw_bar.get("h"), quant=_PRICE_QUANT)
    low_usd = _parse_decimal(raw_bar.get("l"), quant=_PRICE_QUANT)
    close_usd = _parse_decimal(raw_bar.get("c"), quant=_PRICE_QUANT)
    volume = _parse_int(raw_bar.get("v"))
    if (
        trade_date is None
        or open_usd is None
        or high_usd is None
        or low_usd is None
        or close_usd is None
        or volume is None
    ):
        return None

    vwap_raw = _parse_decimal(raw_bar.get("vw"), quant=_PRICE_QUANT)
    vwap_usd = vwap_raw if vwap_raw is not None and vwap_raw > 0 else None
    trade_count = _parse_int(raw_bar.get("n"))
    if trade_count is not None and trade_count < 0:
        trade_count = None

    content_hash = _sha256_canonical(
        {
            "us_ticker": str(ticker),
            "trade_date": trade_date.isoformat(),
            "open_usd": str(open_usd),
            "high_usd": str(high_usd),
            "low_usd": str(low_usd),
            "close_usd": str(close_usd),
            "volume": volume,
            "vwap_usd": str(vwap_usd) if vwap_usd is not None else None,
            "trade_count": trade_count,
            "feed": feed,
            "adjustment": adjustment,
        }
    )
    return UsDailyBar(
        us_ticker=ticker,
        trade_date=trade_date,
        open_usd=open_usd,
        high_usd=high_usd,
        low_usd=low_usd,
        close_usd=close_usd,
        volume=volume,
        vwap_usd=vwap_usd,
        trade_count=trade_count,
        observed_at=observed_at,
        content_sha256=content_hash,
        feed=feed,
        adjustment=adjustment,
    )


def _parse_symbol_bars(
    ticker: UsTicker,
    raw_items: Sequence[Any],
    *,
    observed_at: datetime,
    feed: Literal["iex", "sip"],
    adjustment: Literal["raw", "split", "dividend", "all"],
) -> list[UsDailyBar]:
    bars: list[UsDailyBar] = []
    for item in raw_items:
        if not isinstance(item, Mapping):
            continue
        bar = _parse_single_alpaca_bar(
            ticker,
            item,
            observed_at=observed_at,
            feed=feed,
            adjustment=adjustment,
        )
        if bar is not None:
            bars.append(bar)
        else:
            logger.warning("Skipping malformed Alpaca bar for %s: %r", ticker, item)
    return bars


def parse_alpaca_bars_page(
    payload: Mapping[str, Any],
    *,
    observed_at: datetime,
    feed: Literal["iex", "sip"] = "sip",
    adjustment: Literal["raw", "split", "dividend", "all"] = "split",
) -> tuple[list[UsDailyBar], str | None]:
    """Parse one Alpaca /v2/stocks/bars multi-symbol response page."""
    _require_tz_aware(observed_at, "observed_at")
    bars_map = payload.get(_ALPACA_BARS_KEY)
    if not isinstance(bars_map, Mapping):
        return [], None

    parsed: list[UsDailyBar] = []
    for raw_symbol, raw_items in bars_map.items():
        if not isinstance(raw_items, Sequence) or isinstance(raw_items, (str, bytes)):
            continue
        ticker = parse_us_ticker(str(raw_symbol))
        parsed.extend(
            _parse_symbol_bars(
                ticker,
                raw_items,
                observed_at=observed_at,
                feed=feed,
                adjustment=adjustment,
            )
        )

    next_token_raw = payload.get(_ALPACA_NEXT_TOKEN_KEY)
    next_token = str(next_token_raw) if isinstance(next_token_raw, str) and next_token_raw else None
    return parsed, next_token


def _positive_or_none(value: Decimal | None) -> Decimal | None:
    if value is None or value <= 0:
        return None
    return value


def _non_negative_or_none(value: Decimal | None) -> Decimal | None:
    if value is None or value < 0:
        return None
    return value


def parse_finnhub_metrics(
    us_ticker: UsTicker,
    payload: Mapping[str, Any],
    *,
    observed_at: datetime,
    currency: str = "USD",
) -> UsFundamentalsSnapshot | None:
    """Parse Finnhub /stock/metric?metric=all response into a content-hashed snapshot."""
    _require_tz_aware(observed_at, "observed_at")
    normalized_currency = parse_iso_currency(currency)
    metric = payload.get(_FINNHUB_METRIC_KEY)
    if not isinstance(metric, Mapping) or not metric:
        return None

    market_cap_m = _non_negative_or_none(_parse_decimal(metric.get("marketCapitalization"), quant=_PRICE_QUANT))
    pe_ttm = _parse_decimal(metric.get("peTTM"), quant=_PCT_QUANT)
    eps_ttm = _parse_decimal(metric.get("epsTTM"), quant=_PRICE_QUANT)
    week52_high = _positive_or_none(_parse_decimal(metric.get("52WeekHigh"), quant=_PRICE_QUANT))
    week52_low = _positive_or_none(_parse_decimal(metric.get("52WeekLow"), quant=_PRICE_QUANT))
    week52_high_date = _parse_iso_date(metric.get("52WeekHighDate"))
    week52_low_date = _parse_iso_date(metric.get("52WeekLowDate"))
    revenue_growth_ttm_yoy_pct = _parse_decimal(metric.get("revenueGrowthTTMYoy"), quant=_PCT_QUANT)
    gross_margin_ttm_pct = _parse_decimal(metric.get("grossMarginTTM"), quant=_PCT_QUANT)
    operating_margin_ttm_pct = _parse_decimal(metric.get("operatingMarginTTM"), quant=_PCT_QUANT)
    roe_ttm_pct = _parse_decimal(metric.get("roeTTM"), quant=_PCT_QUANT)
    beta = _parse_decimal(metric.get("beta"), quant=_PCT_QUANT)
    dividend_yield_annual_pct = _parse_decimal(
        metric.get("dividendYieldIndicatedAnnual"), quant=_PCT_QUANT
    )

    canonical_fields = {
        "us_ticker": str(us_ticker),
        "currency": normalized_currency,
        "market_cap_m": str(market_cap_m) if market_cap_m is not None else None,
        "pe_ttm": str(pe_ttm) if pe_ttm is not None else None,
        "eps_ttm": str(eps_ttm) if eps_ttm is not None else None,
        "week52_high": str(week52_high) if week52_high is not None else None,
        "week52_low": str(week52_low) if week52_low is not None else None,
        "week52_high_date": week52_high_date.isoformat() if week52_high_date else None,
        "week52_low_date": week52_low_date.isoformat() if week52_low_date else None,
        "revenue_growth_ttm_yoy_pct": (
            str(revenue_growth_ttm_yoy_pct) if revenue_growth_ttm_yoy_pct is not None else None
        ),
        "gross_margin_ttm_pct": (
            str(gross_margin_ttm_pct) if gross_margin_ttm_pct is not None else None
        ),
        "operating_margin_ttm_pct": (
            str(operating_margin_ttm_pct) if operating_margin_ttm_pct is not None else None
        ),
        "roe_ttm_pct": str(roe_ttm_pct) if roe_ttm_pct is not None else None,
        "beta": str(beta) if beta is not None else None,
        "dividend_yield_annual_pct": (
            str(dividend_yield_annual_pct) if dividend_yield_annual_pct is not None else None
        ),
    }
    if all(v is None for k, v in canonical_fields.items() if k not in {"us_ticker", "currency"}):
        return None

    return UsFundamentalsSnapshot(
        us_ticker=us_ticker,
        observed_at=observed_at,
        market_cap_m=market_cap_m,
        pe_ttm=pe_ttm,
        eps_ttm=eps_ttm,
        week52_high=week52_high,
        week52_low=week52_low,
        week52_high_date=week52_high_date,
        week52_low_date=week52_low_date,
        revenue_growth_ttm_yoy_pct=revenue_growth_ttm_yoy_pct,
        gross_margin_ttm_pct=gross_margin_ttm_pct,
        operating_margin_ttm_pct=operating_margin_ttm_pct,
        roe_ttm_pct=roe_ttm_pct,
        beta=beta,
        dividend_yield_annual_pct=dividend_yield_annual_pct,
        content_sha256=_sha256_canonical(canonical_fields),
        raw_metrics=dict(metric),
        currency=normalized_currency,
    )


def parse_finnhub_filings(
    us_ticker: UsTicker,
    payload: Sequence[Any],
    *,
    observed_at: datetime,
    allowed_forms: Sequence[str] | None = DEFAULT_SEC_CORE_FORMS,
) -> list[UsSecFiling]:
    """Parse Finnhub /stock/filings array; normalize US Eastern acceptedDate to UTC."""
    _require_tz_aware(observed_at, "observed_at")
    allowed = {f.strip().upper() for f in allowed_forms} if allowed_forms is not None else None

    seen: set[AccessionNumber] = set()
    filings: list[UsSecFiling] = []
    for item in payload:
        if not isinstance(item, Mapping):
            continue
        access_raw = str(item.get("accessNumber") or "").strip()
        form = str(item.get("form") or "").strip().upper()
        filed_date = _parse_iso_date(item.get("filedDate"))
        if not access_raw or not form or filed_date is None:
            continue
        if allowed is not None and form not in allowed:
            continue
        access_number = AccessionNumber(access_raw)
        if access_number in seen:
            continue
        seen.add(access_number)
        accepted_at = _parse_et_timestamp_to_utc(item.get("acceptedDate"), filed_date)
        filings.append(
            UsSecFiling(
                us_ticker=us_ticker,
                access_number=access_number,
                cik=str(item.get("cik") or "").strip(),
                form=form,
                filed_date=filed_date,
                accepted_at=accepted_at,
                report_url=str(item.get("reportUrl") or "").strip(),
                filing_url=str(item.get("filingUrl") or "").strip(),
                observed_at=observed_at,
            )
        )
    return filings


# --- Pure Cross-Market Analytical Calculators ---


def _pct_change(current: Decimal, prior: Decimal) -> Decimal | None:
    if prior <= 0:
        return None
    return (((current - prior) / prior) * Decimal("100")).quantize(_PCT_QUANT)


def compute_trailing_returns(
    bars_asc: Sequence[UsDailyBar],
    *,
    week52_high_usd: Decimal | None = None,
) -> TrailingReturns:
    """Compute deterministic 1D/5D/20D/60D returns and 52-week drawdown from ascending bars."""
    if not bars_asc:
        return TrailingReturns(None, None, None, None, None, None, None)

    latest = bars_asc[-1]
    n = len(bars_asc)

    def _ret(lookback: int) -> Decimal | None:
        if n <= lookback:
            return None
        return _pct_change(latest.close_usd, bars_asc[-1 - lookback].close_usd)

    drawdown = (
        _pct_change(latest.close_usd, week52_high_usd)
        if week52_high_usd is not None and week52_high_usd > 0
        else None
    )
    return TrailingReturns(
        latest_trade_date=latest.trade_date,
        latest_close_usd=latest.close_usd,
        ret_1d_pct=_ret(1),
        ret_5d_pct=_ret(5),
        ret_20d_pct=_ret(20),
        ret_60d_pct=_ret(60),
        drawdown_from_52w_high_pct=drawdown,
    )


def compute_signal_consensus(
    signals: Sequence[SignalView], us_ticker: UsTicker
) -> SignalConsensus:
    """Compute confidence-weighted directional tally across signal links for `us_ticker`."""
    counts = {
        ImpactDirection.POSITIVE: 0,
        ImpactDirection.NEGATIVE: 0,
        ImpactDirection.NEUTRAL: 0,
        ImpactDirection.MIXED: 0,
    }
    weighted_sum = Decimal("0")
    directional_weight = Decimal("0")

    for view in signals:
        for link in view.links:
            if link.us_ticker != us_ticker:
                continue
            counts[link.impact_direction] += 1
            weight = Decimal(str(link.confidence))
            if link.impact_direction is ImpactDirection.POSITIVE:
                weighted_sum += weight
                directional_weight += weight
            elif link.impact_direction is ImpactDirection.NEGATIVE:
                weighted_sum -= weight
                directional_weight += weight

    score = (weighted_sum / directional_weight).quantize(_PCT_QUANT) if directional_weight > 0 else None
    direction = _consensus_direction_from_counts(counts, score)
    return SignalConsensus(
        positive_count=counts[ImpactDirection.POSITIVE],
        negative_count=counts[ImpactDirection.NEGATIVE],
        neutral_count=counts[ImpactDirection.NEUTRAL],
        mixed_count=counts[ImpactDirection.MIXED],
        confidence_weighted_score=score,
        consensus_direction=direction,
    )


def _consensus_direction_from_counts(
    counts: Mapping[ImpactDirection, int], score: Decimal | None
) -> ImpactDirection:
    pos = counts[ImpactDirection.POSITIVE]
    neg = counts[ImpactDirection.NEGATIVE]
    if pos == 0 and neg == 0:
        return ImpactDirection.MIXED if counts[ImpactDirection.MIXED] > 0 else ImpactDirection.NEUTRAL
    if score is None:
        return ImpactDirection.NEUTRAL
    if score >= Decimal("0.2000"):
        return ImpactDirection.POSITIVE
    if score <= Decimal("-0.2000"):
        return ImpactDirection.NEGATIVE
    return ImpactDirection.MIXED


def _find_prior_bar_index(bars_asc: Sequence[UsDailyBar], published_at: datetime) -> int | None:
    cutoff_date = effective_us_trade_date(published_at)
    prior_idx: int | None = None
    for idx, bar in enumerate(bars_asc):
        if bar.trade_date <= cutoff_date:
            prior_idx = idx
        else:
            break
    return prior_idx


def _extract_signal_yoy_pct(view: SignalView) -> Decimal | None:
    payload = view.signal.payload
    raw = payload.get("ytd_yoy_pct") if view.signal.report_type.value == "lny_combined_jan_feb" else payload.get("yoy_pct")
    return _parse_decimal(raw, quant=_PCT_QUANT)


def _scope_study_inputs(
    signals: Sequence[SignalView],
    bars_asc: Sequence[UsDailyBar],
    as_of: datetime | None,
) -> tuple[list[SignalView], list[UsDailyBar]]:
    if as_of is None:
        return list(signals), list(bars_asc)
    _require_tz_aware(as_of, "as_of")
    bar_cutoff = effective_us_trade_date(as_of)
    return (
        [s for s in signals if s.signal.published_at <= as_of],
        [b for b in bars_asc if b.trade_date <= bar_cutoff],
    )


def _mean_pct(values: Sequence[Decimal]) -> Decimal | None:
    if not values:
        return None
    return (sum(values, Decimal("0")) / Decimal(len(values))).quantize(_PCT_QUANT)


def _summarize_event_reactions(events: Sequence[RevenueEventReaction]) -> EventReactionSummary:
    pos_t5: list[Decimal] = []
    neg_t5: list[Decimal] = []
    hits = 0
    for event in events:
        if event.ret_t5_pct is None:
            continue
        if event.impact_direction is ImpactDirection.POSITIVE:
            pos_t5.append(event.ret_t5_pct)
            hits += int(event.ret_t5_pct > 0)
        elif event.impact_direction is ImpactDirection.NEGATIVE:
            neg_t5.append(event.ret_t5_pct)
            hits += int(event.ret_t5_pct < 0)

    directional_t5_total = len(pos_t5) + len(neg_t5)
    hit_rate = (
        (Decimal(hits) / Decimal(directional_t5_total)).quantize(_PCT_QUANT)
        if directional_t5_total > 0
        else None
    )
    return EventReactionSummary(
        event_count=len(events),
        avg_ret_t5_on_positive_pct=_mean_pct(pos_t5),
        avg_ret_t5_on_negative_pct=_mean_pct(neg_t5),
        hit_rate_t5=hit_rate,
    )


def compute_event_reactions(
    us_ticker: UsTicker,
    signals: Sequence[SignalView],
    bars_asc: Sequence[UsDailyBar],
    *,
    as_of: datetime | None = None,
) -> EventReactionStudy:
    """Compute look-ahead-safe T0/T+1/T+5/T+20 US price reactions after TW signal releases."""
    scoped_signals, scoped_bars = _scope_study_inputs(signals, bars_asc, as_of)
    events: list[RevenueEventReaction] = []
    for view in scoped_signals:
        link = next((lnk for lnk in view.links if lnk.us_ticker == us_ticker), None)
        if link is None:
            continue
        events.append(_build_single_event_reaction(view, link.impact_direction, scoped_bars))

    return EventReactionStudy(
        us_ticker=us_ticker,
        as_of=as_of,
        events=tuple(events),
        summary=_summarize_event_reactions(events),
    )


def _build_single_event_reaction(
    view: SignalView,
    direction: ImpactDirection,
    bars_asc: Sequence[UsDailyBar],
) -> RevenueEventReaction:
    prior_idx = _find_prior_bar_index(bars_asc, view.signal.published_at)
    if prior_idx is None:
        return RevenueEventReaction(
            signal_id=view.signal_id,
            source_ticker=view.signal.source_ticker,
            source_name=view.signal.source_name,
            as_of_period=view.signal.as_of_period.to_iso(),
            report_type=view.signal.report_type.value,
            published_at=view.signal.published_at,
            impact_direction=direction,
            tw_yoy_pct=_extract_signal_yoy_pct(view),
            prior_close_date=None,
            prior_close_usd=None,
            t0_trade_date=None,
            ret_t0_pct=None,
            ret_t1_pct=None,
            ret_t5_pct=None,
            ret_t20_pct=None,
        )

    prior_bar = bars_asc[prior_idx]
    t0_idx = prior_idx + 1

    def _ret_at(offset: int) -> Decimal | None:
        target = t0_idx + offset
        if target >= len(bars_asc):
            return None
        return _pct_change(bars_asc[target].close_usd, prior_bar.close_usd)

    t0_date = bars_asc[t0_idx].trade_date if t0_idx < len(bars_asc) else None
    return RevenueEventReaction(
        signal_id=view.signal_id,
        source_ticker=view.signal.source_ticker,
        source_name=view.signal.source_name,
        as_of_period=view.signal.as_of_period.to_iso(),
        report_type=view.signal.report_type.value,
        published_at=view.signal.published_at,
        impact_direction=direction,
        tw_yoy_pct=_extract_signal_yoy_pct(view),
        prior_close_date=prior_bar.trade_date,
        prior_close_usd=prior_bar.close_usd,
        t0_trade_date=t0_date,
        ret_t0_pct=_ret_at(0),
        ret_t1_pct=_ret_at(1),
        ret_t5_pct=_ret_at(5),
        ret_t20_pct=_ret_at(20),
    )
