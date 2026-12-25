from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum
from pathlib import Path
from typing import Literal, NewType, cast

TwCode = NewType("TwCode", str)
UsTicker = NewType("UsTicker", str)
Sha256Hex = NewType("Sha256Hex", str)

_TW_CODE_RE = re.compile(r"^[0-9A-Z]{4,6}$")
_US_TICKER_RE = re.compile(r"^[A-Z0-9.\-]{1,10}$")
_ISO_YM_RE = re.compile(r"^([0-9]{4})-(0[1-9]|1[0-2])$")
_MISSING_SENTINELS = frozenset({"", "-", "--", "n/a", "na", "null", "none"})

# Private TWSE/TPEx OpenAPI wire field names (isolated inside domain.py)
_FIELD_REPORT_DATE = "出表日期"
_FIELD_PERIOD_YM = "資料年月"
_FIELD_COMPANY_CODE = "公司代號"
_FIELD_COMPANY_NAME = "公司名稱"
_FIELD_INDUSTRY = "產業別"
_FIELD_REVENUE = "營業收入-當月營收"
_FIELD_PRIOR_MONTH_REV = "營業收入-上月營收"
_FIELD_PRIOR_YEAR_REV = "營業收入-去年當月營收"
_FIELD_MOM_PCT = "營業收入-上月比較增減(%)"
_FIELD_YOY_PCT = "營業收入-去年同月增減(%)"
_FIELD_YTD_REV = "累計營業收入-當月累計營收"
_FIELD_PRIOR_YEAR_YTD_REV = "累計營業收入-去年累計營收"
_FIELD_YTD_YOY_PCT = "累計營業收入-前期比較增減(%)"
_FIELD_REMARKS = "備註"


class Market(StrEnum):
    TWSE = "TWSE"
    TPEX = "TPEX"


class SourceOrigin(StrEnum):
    LIVE_OPENAPI = "live_openapi"
    HISTORICAL_BACKFILL = "historical_backfill"
    MANUAL_SEED = "manual_seed"


class ObservedAtPrecision(StrEnum):
    EXACT = "exact"
    DATE_ONLY = "date_only"
    ESTIMATED_FILING_DEADLINE = "estimated_filing_deadline"


class SignalKind(StrEnum):
    MONTHLY_REVENUE = "monthly_revenue"
    LNY_COMBINED_JAN_FEB = "lny_combined_jan_feb"


class LinkKind(StrEnum):
    ADR_1TO1 = "adr_1to1"
    CUSTOMER = "customer"
    SUPPLIER = "supplier"
    EQUIPMENT_VENDOR = "equipment_vendor"
    DIRECT_PEER = "direct_peer"


class Polarity(StrEnum):
    POSITIVE_READTHROUGH = "positive_readthrough"
    INVERSE_READTHROUGH = "inverse_readthrough"
    MIXED_READTHROUGH = "mixed_readthrough"


class ImpactDirection(StrEnum):
    POSITIVE = "positive"
    NEGATIVE = "negative"
    NEUTRAL = "neutral"
    MIXED = "mixed"


class _RevenueCue(StrEnum):
    UP = "up"
    DOWN = "down"
    FLAT = "flat"
    UNKNOWN = "unknown"


_DIRECTION_MATRIX: dict[tuple[_RevenueCue, Polarity], ImpactDirection] = {
    (_RevenueCue.UP, Polarity.POSITIVE_READTHROUGH): ImpactDirection.POSITIVE,
    (_RevenueCue.DOWN, Polarity.POSITIVE_READTHROUGH): ImpactDirection.NEGATIVE,
    (_RevenueCue.FLAT, Polarity.POSITIVE_READTHROUGH): ImpactDirection.NEUTRAL,
    (_RevenueCue.UNKNOWN, Polarity.POSITIVE_READTHROUGH): ImpactDirection.NEUTRAL,
    (_RevenueCue.UP, Polarity.INVERSE_READTHROUGH): ImpactDirection.NEGATIVE,
    (_RevenueCue.DOWN, Polarity.INVERSE_READTHROUGH): ImpactDirection.POSITIVE,
    (_RevenueCue.FLAT, Polarity.INVERSE_READTHROUGH): ImpactDirection.NEUTRAL,
    (_RevenueCue.UNKNOWN, Polarity.INVERSE_READTHROUGH): ImpactDirection.NEUTRAL,
    (_RevenueCue.UP, Polarity.MIXED_READTHROUGH): ImpactDirection.MIXED,
    (_RevenueCue.DOWN, Polarity.MIXED_READTHROUGH): ImpactDirection.MIXED,
    (_RevenueCue.FLAT, Polarity.MIXED_READTHROUGH): ImpactDirection.NEUTRAL,
    (_RevenueCue.UNKNOWN, Polarity.MIXED_READTHROUGH): ImpactDirection.NEUTRAL,
}


def _require_tz_aware(dt: datetime, label: str) -> None:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{label} must be timezone-aware")


@dataclass(frozen=True, slots=True, order=True)
class YearMonth:
    """Validated Gregorian calendar month (YYYY-MM)."""

    year: int
    month: int

    def __post_init__(self) -> None:
        if not (1912 <= self.year <= 2100 and 1 <= self.month <= 12):
            raise ValueError(f"Invalid YearMonth: {self.year}-{self.month:02d}")

    def to_date(self) -> date:
        return date(self.year, self.month, 1)

    def to_iso(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    @classmethod
    def from_iso(cls, value: str) -> YearMonth:
        match = _ISO_YM_RE.fullmatch(value.strip())
        if match is None:
            raise ValueError(f"Invalid ISO YearMonth: {value!r}")
        return cls(int(match.group(1)), int(match.group(2)))

    @classmethod
    def from_roc(cls, value: str) -> YearMonth:
        cleaned = value.strip()
        if not cleaned.isdigit() or len(cleaned) not in (4, 5):
            raise ValueError(f"Invalid ROC YearMonth: {value!r}")
        roc_year = int(cleaned[:-2])
        month = int(cleaned[-2:])
        return cls(roc_year + 1911, month)


def parse_tw_code(raw: str) -> TwCode:
    normalized = raw.strip().upper()
    if not _TW_CODE_RE.fullmatch(normalized):
        raise ValueError(f"Invalid Taiwan company code: {raw!r}")
    return TwCode(normalized)


def parse_us_ticker(raw: str) -> UsTicker:
    normalized = raw.strip().upper()
    if not _US_TICKER_RE.fullmatch(normalized):
        raise ValueError(f"Invalid US ticker: {raw!r}")
    return UsTicker(normalized)


def parse_roc_date(raw: str) -> date:
    cleaned = raw.strip()
    if not cleaned.isdigit() or len(cleaned) not in (6, 7):
        raise ValueError(f"Invalid ROC date: {raw!r}")
    roc_year = int(cleaned[:-4])
    month = int(cleaned[-4:-2])
    day = int(cleaned[-2:])
    return date(roc_year + 1911, month, day)


@dataclass(frozen=True, slots=True)
class SignalPolicy:
    """Configurable YoY neutrality deadband for deterministic impact direction."""

    yoy_neutral_deadband_pct: Decimal = Decimal("2.0")

    def __post_init__(self) -> None:
        if self.yoy_neutral_deadband_pct < Decimal("0"):
            raise ValueError("yoy_neutral_deadband_pct must be >= 0")


# --- Unified TW-to-US Entity Links ---


@dataclass(frozen=True, slots=True)
class AdrEntityLink:
    tw_code: TwCode
    tw_name: str
    us_ticker: UsTicker
    relationship: str
    adr_exchange: str
    adr_ratio: str
    active: bool = True
    id: int | None = None
    link_kind: Literal[LinkKind.ADR_1TO1] = LinkKind.ADR_1TO1
    polarity: Literal[Polarity.POSITIVE_READTHROUGH] = Polarity.POSITIVE_READTHROUGH
    confidence: float = 1.0

    def __post_init__(self) -> None:
        if not self.tw_name.strip():
            raise ValueError("tw_name must be non-empty")
        if not self.relationship.strip():
            raise ValueError("relationship must be non-empty")
        if not self.adr_exchange.strip() or not self.adr_ratio.strip():
            raise ValueError("ADR links require non-empty adr_exchange and adr_ratio")
        if self.confidence != 1.0:
            raise ValueError("ADR links require confidence == 1.0")


@dataclass(frozen=True, slots=True)
class SupplyChainEntityLink:
    tw_code: TwCode
    tw_name: str
    us_ticker: UsTicker
    link_kind: Literal[
        LinkKind.CUSTOMER,
        LinkKind.SUPPLIER,
        LinkKind.EQUIPMENT_VENDOR,
        LinkKind.DIRECT_PEER,
    ]
    polarity: Polarity
    confidence: float
    relationship: str
    active: bool = True
    id: int | None = None

    def __post_init__(self) -> None:
        if not self.tw_name.strip():
            raise ValueError("tw_name must be non-empty")
        if not self.relationship.strip():
            raise ValueError("relationship must be non-empty")
        if not (0.0 <= self.confidence <= 1.0):
            raise ValueError(f"confidence must be in [0.0, 1.0], got {self.confidence}")


EntityLink = AdrEntityLink | SupplyChainEntityLink


def _parse_single_entity_link(raw_item: object, index: int) -> EntityLink:
    if not isinstance(raw_item, dict):
        raise ValueError(f"Seed item {index} must be a JSON object")
    item = cast(dict[str, object], raw_item)
    tw_code = parse_tw_code(str(item["tw_code"]))
    tw_name = str(item["tw_name"]).strip()
    us_ticker = parse_us_ticker(str(item["us_ticker"]))
    link_kind = LinkKind(str(item["link_kind"]))
    polarity = Polarity(str(item["polarity"]))
    confidence = float(str(item["confidence"]))
    relationship = str(item["relationship"]).strip()
    active = bool(item.get("active", True))

    if link_kind is LinkKind.ADR_1TO1:
        if polarity is not Polarity.POSITIVE_READTHROUGH or confidence != 1.0:
            raise ValueError(
                f"ADR seed item {index} ({tw_code}->{us_ticker}) must have "
                "positive_readthrough polarity and confidence 1.0"
            )
        return AdrEntityLink(
            tw_code=tw_code,
            tw_name=tw_name,
            us_ticker=us_ticker,
            relationship=relationship,
            adr_exchange=str(item["adr_exchange"]).strip(),
            adr_ratio=str(item["adr_ratio"]).strip(),
            active=active,
        )

    if item.get("adr_exchange") is not None or item.get("adr_ratio") is not None:
        raise ValueError(f"Non-ADR seed item {index} must not set adr_exchange or adr_ratio")
    return SupplyChainEntityLink(
        tw_code=tw_code,
        tw_name=tw_name,
        us_ticker=us_ticker,
        link_kind=link_kind,
        polarity=polarity,
        confidence=confidence,
        relationship=relationship,
        active=active,
    )


def load_entity_links_seed(path: Path) -> tuple[EntityLink, ...]:
    """Load and validate data/seeds/tw_us_entity_links.json."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list) or not raw:
        raise ValueError(f"Entity links seed at {path} must be a non-empty JSON array")

    links: list[EntityLink] = []
    seen_pairs: set[tuple[TwCode, UsTicker]] = set()
    seen_adr_tw: set[TwCode] = set()
    seen_adr_us: set[UsTicker] = set()

    for idx, raw_item in enumerate(raw):
        link = _parse_single_entity_link(raw_item, idx)
        pair = (link.tw_code, link.us_ticker)
        if pair in seen_pairs:
            raise ValueError(f"Duplicate entity link pair in seed: {pair}")
        seen_pairs.add(pair)
        if isinstance(link, AdrEntityLink):
            if link.tw_code in seen_adr_tw or link.us_ticker in seen_adr_us:
                raise ValueError(f"Duplicate 1:1 ADR mapping in seed: {pair}")
            seen_adr_tw.add(link.tw_code)
            seen_adr_us.add(link.us_ticker)
        links.append(link)

    return tuple(links)


# --- Snapshots, Canonical Revenue, and Quarantine ---


@dataclass(frozen=True, slots=True)
class RawSnapshot:
    market: Market
    source_origin: SourceOrigin
    source_url: str
    observed_at: datetime
    observed_at_precision: ObservedAtPrecision
    payload_sha256: Sha256Hex
    row_count: int
    raw_payload_json: str

    def __post_init__(self) -> None:
        _require_tz_aware(self.observed_at, "RawSnapshot.observed_at")
        if self.row_count <= 0:
            raise ValueError("RawSnapshot.row_count must be > 0")


@dataclass(frozen=True, slots=True)
class MonthlyRevenue:
    """Canonical parsed TWSE/TPEx monthly revenue record (amounts in thousands of NTD)."""

    market: Market
    company_code: TwCode
    company_name: str
    industry: str | None
    period_month: YearMonth
    report_date: date
    source_origin: SourceOrigin
    observed_at_precision: ObservedAtPrecision
    observed_at: datetime
    revenue_k: int | None
    prior_month_revenue_k: int | None
    prior_year_revenue_k: int | None
    mom_pct: Decimal | None
    yoy_pct: Decimal | None
    ytd_revenue_k: int | None
    prior_year_ytd_revenue_k: int | None
    ytd_yoy_pct: Decimal | None
    remarks: str | None
    content_sha256: Sha256Hex

    def __post_init__(self) -> None:
        _require_tz_aware(self.observed_at, "MonthlyRevenue.observed_at")


@dataclass(frozen=True, slots=True)
class RevenueRevision:
    """Canonical revenue row enriched with view-derived SCD2 and LNY metadata."""

    id: int
    snapshot_id: int
    revenue: MonthlyRevenue
    superseded_at: datetime | None
    is_current: bool
    revision_no: int
    prior_revision_revenue_k: int | None

    @property
    def is_lny_window(self) -> bool:
        return self.revenue.period_month.month in (1, 2)

    @property
    def is_lny_clean_ytd(self) -> bool:
        return self.revenue.period_month.month == 2


@dataclass(frozen=True, slots=True)
class QuarantineDraft:
    market: Market
    source_doc_id: str
    source_url: str
    reason: str
    raw_row_json: str


@dataclass(frozen=True, slots=True)
class RawParseResult:
    snapshot: RawSnapshot
    report_date_max: date | None
    records: tuple[MonthlyRevenue, ...]
    quarantined: tuple[QuarantineDraft, ...]
    parsed_quarantine_ids: tuple[str, ...]


# --- Signals, Queries, Summaries & Errors ---


@dataclass(frozen=True, slots=True)
class SignalUsLink:
    us_ticker: UsTicker
    mapping_type: LinkKind
    confidence: float
    impact_direction: ImpactDirection
    relationship: str
    evidence_quote: str
    entity_link_id: int | None = None


@dataclass(frozen=True, slots=True)
class CrossMarketSignal:
    """Immutable signal envelope. impact_direction lives strictly on SignalUsLink."""

    source_doc_id: str
    revenue_row_id: int
    report_type: SignalKind
    source_ticker: TwCode
    source_name: str
    title: str
    source_url: str
    published_at: datetime
    as_of_period: YearMonth
    english_summary: str
    tags: tuple[str, ...]
    payload: dict[str, object]
    source_market: Literal["TW"] = "TW"

    def __post_init__(self) -> None:
        _require_tz_aware(self.published_at, "CrossMarketSignal.published_at")
        if self.report_type is SignalKind.LNY_COMBINED_JAN_FEB and self.as_of_period.month != 2:
            raise ValueError("lny_combined_jan_feb signal may only be emitted for month 02")


@dataclass(frozen=True, slots=True)
class SignalBundle:
    signal: CrossMarketSignal
    links: tuple[SignalUsLink, ...]


@dataclass(frozen=True, slots=True)
class SignalView:
    signal_id: int
    signal: CrossMarketSignal
    links: tuple[SignalUsLink, ...]


@dataclass(frozen=True, slots=True)
class RevenueQuery:
    as_of: datetime | None = None
    company_codes: tuple[TwCode, ...] = ()
    markets: tuple[Market, ...] = ()
    period_start: YearMonth | None = None
    period_end: YearMonth | None = None
    include_history: bool = False
    exclude_backfill: bool = False
    limit: int = 500

    def __post_init__(self) -> None:
        if self.as_of is not None:
            _require_tz_aware(self.as_of, "RevenueQuery.as_of")
        if self.as_of is not None and self.include_history:
            raise ValueError("Set either as_of or include_history, not both")
        if self.limit <= 0:
            raise ValueError("limit must be > 0")


@dataclass(frozen=True, slots=True)
class SignalQuery:
    """Query contract for downstream US equity consumers."""

    as_of: datetime | None = None
    since_published_at: datetime | None = None
    us_tickers: tuple[UsTicker, ...] = ()
    tw_codes: tuple[TwCode, ...] = ()
    as_of_periods: tuple[YearMonth, ...] = ()
    report_types: tuple[SignalKind, ...] = ()
    impact_directions: tuple[ImpactDirection, ...] = ()
    exclude_lny_distorted: bool = True
    exclude_backfill: bool = False
    dedupe_revisions: bool = True
    min_confidence: float = 0.0
    limit: int = 100

    def __post_init__(self) -> None:
        if self.as_of is not None:
            _require_tz_aware(self.as_of, "SignalQuery.as_of")
        if self.since_published_at is not None:
            _require_tz_aware(self.since_published_at, "SignalQuery.since_published_at")
        if not (0.0 <= self.min_confidence <= 1.0):
            raise ValueError("min_confidence must be in [0.0, 1.0]")
        if self.limit <= 0:
            raise ValueError("limit must be > 0")


@dataclass(frozen=True, slots=True)
class MarketIngestionResult:
    market: Market
    snapshot_skipped: bool
    rows_parsed: int
    rows_inserted: int
    rows_unchanged: int
    signals_emitted: int
    links_upserted: int
    rows_quarantined: int
    quarantine_cleared: int


@dataclass(frozen=True, slots=True)
class IngestionSummary:
    results: tuple[MarketIngestionResult, ...]
    failed_markets: tuple[tuple[Market, str], ...] = ()
    started_at: datetime = field(default_factory=lambda: datetime.now(UTC))


class SourceFetchError(RuntimeError):
    """Raised on failed HTTP fetch, non-JSON payload, or empty OpenAPI array."""

    def __init__(self, market: Market, url: str, detail: str) -> None:
        self.market = market
        self.url = url
        self.detail = detail
        super().__init__(f"{market.value} fetch failed for {url}: {detail}")


class SystemicIngestionError(RuntimeError):
    """Raised after healthy market flushes finish so Prefect Cloud marks the run Failed."""

    def __init__(self, reasons: Sequence[str], summary: IngestionSummary) -> None:
        self.reasons = tuple(reasons)
        self.summary = summary
        joined = "; ".join(self.reasons)
        super().__init__(f"Systemic ingestion failure ({len(self.reasons)}): {joined}")


# --- Pure Parsing & Normalization Helpers ---


def _clean_text(value: object) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    if cleaned.lower() in _MISSING_SENTINELS:
        return None
    return cleaned


def _parse_optional_int(value: object, field_name: str) -> int | None:
    cleaned = _clean_text(value)
    if cleaned is None:
        return None
    normalized = cleaned.replace(",", "")
    try:
        dec = Decimal(normalized)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid integer for {field_name}: {value!r}") from exc
    if not dec.is_finite() or dec != dec.to_integral_value():
        raise ValueError(f"Non-integral amount for {field_name}: {value!r}")
    return int(dec)


def _parse_optional_decimal(value: object, field_name: str) -> Decimal | None:
    cleaned = _clean_text(value)
    if cleaned is None:
        return None
    normalized = cleaned.replace(",", "").rstrip("%").strip()
    try:
        dec = Decimal(normalized)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal for {field_name}: {value!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"Non-finite decimal for {field_name}: {value!r}")
    return dec.quantize(Decimal("0.0001"))


def _compute_content_sha256(
    *,
    market: Market,
    company_code: TwCode,
    company_name: str,
    industry: str | None,
    period_month: YearMonth,
    revenue_k: int | None,
    prior_month_revenue_k: int | None,
    prior_year_revenue_k: int | None,
    mom_pct: Decimal | None,
    yoy_pct: Decimal | None,
    ytd_revenue_k: int | None,
    prior_year_ytd_revenue_k: int | None,
    ytd_yoy_pct: Decimal | None,
    remarks: str | None,
) -> Sha256Hex:
    """Hash canonical fields EXCLUDING report_date so daily re-exports no-op."""
    canonical = {
        "market": market.value,
        "company_code": str(company_code),
        "company_name": company_name,
        "industry": industry,
        "period_month": period_month.to_iso(),
        "revenue_k": revenue_k,
        "prior_month_revenue_k": prior_month_revenue_k,
        "prior_year_revenue_k": prior_year_revenue_k,
        "mom_pct": str(mom_pct) if mom_pct is not None else None,
        "yoy_pct": str(yoy_pct) if yoy_pct is not None else None,
        "ytd_revenue_k": ytd_revenue_k,
        "prior_year_ytd_revenue_k": prior_year_ytd_revenue_k,
        "ytd_yoy_pct": str(ytd_yoy_pct) if ytd_yoy_pct is not None else None,
        "remarks": remarks,
    }
    encoded = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return Sha256Hex(hashlib.sha256(encoded).hexdigest())


def _build_quarantine_id(market: Market, raw_row: Mapping[str, object], raw_row_json: str) -> str:
    raw_code = str(raw_row.get(_FIELD_COMPANY_CODE, "unknown")).strip().upper() or "unknown"
    raw_ym = str(raw_row.get(_FIELD_PERIOD_YM, "unknown")).strip() or "unknown"
    row_sha = hashlib.sha256(raw_row_json.encode("utf-8")).hexdigest()[:12]
    return f"tw_{market.value.lower()}_malformed_{raw_code}_{raw_ym}_{row_sha}"


def _parse_revenue_row(
    *,
    raw_row: Mapping[str, object],
    market: Market,
    observed_at: datetime,
    source_origin: SourceOrigin,
    observed_at_precision: ObservedAtPrecision,
) -> MonthlyRevenue:
    company_code = parse_tw_code(str(raw_row[_FIELD_COMPANY_CODE]))
    company_name = _clean_text(raw_row.get(_FIELD_COMPANY_NAME))
    if company_name is None:
        raise ValueError("Missing company name")

    period_month = YearMonth.from_roc(str(raw_row[_FIELD_PERIOD_YM]))
    report_date = parse_roc_date(str(raw_row[_FIELD_REPORT_DATE]))
    industry = _clean_text(raw_row.get(_FIELD_INDUSTRY))
    revenue_k = _parse_optional_int(raw_row.get(_FIELD_REVENUE), _FIELD_REVENUE)
    prior_month_revenue_k = _parse_optional_int(
        raw_row.get(_FIELD_PRIOR_MONTH_REV), _FIELD_PRIOR_MONTH_REV
    )
    prior_year_revenue_k = _parse_optional_int(
        raw_row.get(_FIELD_PRIOR_YEAR_REV), _FIELD_PRIOR_YEAR_REV
    )
    mom_pct = _parse_optional_decimal(raw_row.get(_FIELD_MOM_PCT), _FIELD_MOM_PCT)
    yoy_pct = _parse_optional_decimal(raw_row.get(_FIELD_YOY_PCT), _FIELD_YOY_PCT)
    ytd_revenue_k = _parse_optional_int(raw_row.get(_FIELD_YTD_REV), _FIELD_YTD_REV)
    prior_year_ytd_revenue_k = _parse_optional_int(
        raw_row.get(_FIELD_PRIOR_YEAR_YTD_REV), _FIELD_PRIOR_YEAR_YTD_REV
    )
    ytd_yoy_pct = _parse_optional_decimal(raw_row.get(_FIELD_YTD_YOY_PCT), _FIELD_YTD_YOY_PCT)
    remarks = _clean_text(raw_row.get(_FIELD_REMARKS))

    content_sha = _compute_content_sha256(
        market=market,
        company_code=company_code,
        company_name=company_name,
        industry=industry,
        period_month=period_month,
        revenue_k=revenue_k,
        prior_month_revenue_k=prior_month_revenue_k,
        prior_year_revenue_k=prior_year_revenue_k,
        mom_pct=mom_pct,
        yoy_pct=yoy_pct,
        ytd_revenue_k=ytd_revenue_k,
        prior_year_ytd_revenue_k=prior_year_ytd_revenue_k,
        ytd_yoy_pct=ytd_yoy_pct,
        remarks=remarks,
    )

    return MonthlyRevenue(
        market=market,
        company_code=company_code,
        company_name=company_name,
        industry=industry,
        period_month=period_month,
        report_date=report_date,
        source_origin=source_origin,
        observed_at_precision=observed_at_precision,
        observed_at=observed_at,
        revenue_k=revenue_k,
        prior_month_revenue_k=prior_month_revenue_k,
        prior_year_revenue_k=prior_year_revenue_k,
        mom_pct=mom_pct,
        yoy_pct=yoy_pct,
        ytd_revenue_k=ytd_revenue_k,
        prior_year_ytd_revenue_k=prior_year_ytd_revenue_k,
        ytd_yoy_pct=ytd_yoy_pct,
        remarks=remarks,
        content_sha256=content_sha,
    )


def _parse_or_quarantine_row(
    *,
    idx: int,
    item: object,
    market: Market,
    source_url: str,
    payload_sha: Sha256Hex,
    observed_at: datetime,
    source_origin: SourceOrigin,
    observed_at_precision: ObservedAtPrecision,
) -> tuple[MonthlyRevenue, str] | QuarantineDraft:
    if not isinstance(item, dict):
        row_json = json.dumps({"index": idx, "value": item}, ensure_ascii=False)
        return QuarantineDraft(
            market=market,
            source_doc_id=f"tw_{market.value.lower()}_malformed_row_{idx}_{payload_sha[:12]}",
            source_url=source_url,
            reason="Row is not a JSON object",
            raw_row_json=row_json,
        )

    row_dict = cast(dict[str, object], item)
    row_json = json.dumps(row_dict, ensure_ascii=False, sort_keys=True)
    q_id = _build_quarantine_id(market, row_dict, row_json)
    try:
        record = _parse_revenue_row(
            raw_row=row_dict,
            market=market,
            observed_at=observed_at,
            source_origin=source_origin,
            observed_at_precision=observed_at_precision,
        )
    except (KeyError, ValueError) as exc:
        return QuarantineDraft(
            market=market,
            source_doc_id=q_id,
            source_url=source_url,
            reason=str(exc),
            raw_row_json=row_json,
        )
    return record, q_id


def parse_snapshot_payload(
    *,
    market: Market,
    raw_bytes: bytes,
    source_url: str,
    observed_at: datetime,
    source_origin: SourceOrigin = SourceOrigin.LIVE_OPENAPI,
    observed_at_precision: ObservedAtPrecision = ObservedAtPrecision.EXACT,
) -> RawParseResult:
    """Decode and validate TWSE/TPEx JSON array bytes; isolate malformed rows."""
    _require_tz_aware(observed_at, "observed_at")
    try:
        raw_text = raw_bytes.decode("utf-8")
        decoded = json.loads(raw_text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SourceFetchError(market, source_url, f"Invalid UTF-8/JSON payload: {exc}") from exc

    if not isinstance(decoded, list) or len(decoded) == 0:
        raise SourceFetchError(market, source_url, "Payload must be a non-empty JSON array")

    payload_sha = Sha256Hex(hashlib.sha256(raw_bytes).hexdigest())
    snapshot = RawSnapshot(
        market=market,
        source_origin=source_origin,
        source_url=source_url,
        observed_at=observed_at,
        observed_at_precision=observed_at_precision,
        payload_sha256=payload_sha,
        row_count=len(decoded),
        raw_payload_json=raw_text,
    )

    records: list[MonthlyRevenue] = []
    quarantined: list[QuarantineDraft] = []
    parsed_quarantine_ids: list[str] = []

    for idx, item in enumerate(decoded):
        outcome = _parse_or_quarantine_row(
            idx=idx,
            item=item,
            market=market,
            source_url=source_url,
            payload_sha=payload_sha,
            observed_at=observed_at,
            source_origin=source_origin,
            observed_at_precision=observed_at_precision,
        )
        if isinstance(outcome, QuarantineDraft):
            quarantined.append(outcome)
            continue

        record, q_id = outcome
        records.append(record)
        parsed_quarantine_ids.append(q_id)

    report_date_max = max((record.report_date for record in records), default=None)
    return RawParseResult(
        snapshot=snapshot,
        report_date_max=report_date_max,
        records=tuple(records),
        quarantined=tuple(quarantined),
        parsed_quarantine_ids=tuple(parsed_quarantine_ids),
    )


# --- Pure Signal Projection & LNY Denoising ---


def compute_impact_direction(
    yoy_pct: Decimal | None,
    polarity: Polarity,
    policy: SignalPolicy | None = None,
) -> ImpactDirection:
    """Map TW YoY % through neutrality deadband and link polarity."""
    resolved_policy = policy or SignalPolicy()
    if yoy_pct is None:
        cue = _RevenueCue.UNKNOWN
    elif yoy_pct > resolved_policy.yoy_neutral_deadband_pct:
        cue = _RevenueCue.UP
    elif yoy_pct < -resolved_policy.yoy_neutral_deadband_pct:
        cue = _RevenueCue.DOWN
    else:
        cue = _RevenueCue.FLAT
    return _DIRECTION_MATRIX[(cue, polarity)]


def _fmt_ntd_k(value: int | None) -> str:
    return f"NTD {value:,}k" if value is not None else "N/A"


def _fmt_pct(value: Decimal | None) -> str:
    if value is None:
        return "N/A"
    sign = "+" if value > 0 else ""
    return f"{sign}{value:.2f}%"


def _build_source_doc_id(rev: RevenueRevision, kind: SignalKind) -> str:
    obs_utc = rev.revenue.observed_at.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")
    ym_compact = f"{rev.revenue.period_month.year:04d}{rev.revenue.period_month.month:02d}"
    return (
        f"tw_{rev.revenue.market.value.lower()}_{rev.revenue.company_code}_"
        f"{ym_compact}_{kind.value}_{obs_utc}_{rev.revenue.content_sha256[:8]}"
    )


def _build_signal_links(
    *,
    entity_links: Sequence[EntityLink],
    yoy_pct: Decimal | None,
    force_neutral: bool,
    policy: SignalPolicy,
    evidence_quote: str,
) -> tuple[SignalUsLink, ...]:
    built: list[SignalUsLink] = []
    for link in entity_links:
        direction = (
            ImpactDirection.NEUTRAL
            if force_neutral
            else compute_impact_direction(yoy_pct, link.polarity, policy)
        )
        built.append(
            SignalUsLink(
                us_ticker=link.us_ticker,
                mapping_type=link.link_kind,
                confidence=link.confidence,
                impact_direction=direction,
                relationship=link.relationship,
                evidence_quote=evidence_quote,
                entity_link_id=link.id,
            )
        )
    return tuple(built)


def _build_common_signal_tags(rev: RevenueRevision) -> tuple[str, ...]:
    r = rev.revenue
    tags = [r.market.value.lower()]
    if r.industry:
        tags.append(r.industry)
    if rev.revision_no > 1:
        tags.append("restatement")
    if r.source_origin is SourceOrigin.HISTORICAL_BACKFILL:
        tags.append("historical_backfill")
    return tuple(tags)


def _format_standalone_summary(rev: RevenueRevision) -> str:
    r = rev.revenue
    period_iso = r.period_month.to_iso()
    if rev.is_lny_window:
        return (
            f"{r.company_name} ({r.company_code}, {r.market.value}) reported {period_iso} "
            f"revenue of {_fmt_ntd_k(r.revenue_k)} (YoY {_fmt_pct(r.yoy_pct)}, "
            f"MoM {_fmt_pct(r.mom_pct)}). Flagged as Lunar New Year distorted; directional "
            f"impact forced neutral pending Jan+Feb combined figure."
        )
    return (
        f"{r.company_name} ({r.company_code}, {r.market.value}) reported {period_iso} "
        f"revenue of {_fmt_ntd_k(r.revenue_k)} (YoY {_fmt_pct(r.yoy_pct)}, "
        f"MoM {_fmt_pct(r.mom_pct)}; YTD {_fmt_ntd_k(r.ytd_revenue_k)}, "
        f"YTD YoY {_fmt_pct(r.ytd_yoy_pct)})."
    )


def build_signals_for_revenue(
    rev: RevenueRevision,
    entity_links: Sequence[EntityLink],
    source_url: str,
    policy: SignalPolicy | None = None,
) -> tuple[SignalBundle, ...]:
    """Emit deterministic signals for one canonical revenue revision with active US links.

    - Returns () if entity_links is empty (tw_monthly_revenue still retains 100% of issuers).
    - Jan/Feb standalone signals force impact_direction=NEUTRAL and tag 'lny_distorted'.
    - Feb additionally emits 'lny_combined_jan_feb' using native YTD (= Jan+Feb) figures
      without ever mutating prior Jan signals.
    """
    active_links = [link for link in entity_links if link.active]
    if not active_links:
        return ()

    resolved_policy = policy or SignalPolicy()
    r = rev.revenue
    period_iso = r.period_month.to_iso()
    common_tags = _build_common_signal_tags(rev)

    standalone_tags = (
        *common_tags,
        "monthly_revenue",
        "lny_distorted" if rev.is_lny_window else "yoy_clean",
    )
    standalone_evidence = (
        f"{r.market.value} {r.company_code} {period_iso} revenue {_fmt_ntd_k(r.revenue_k)} "
        f"(YoY {_fmt_pct(r.yoy_pct)}, MoM {_fmt_pct(r.mom_pct)})"
    )
    standalone_summary = _format_standalone_summary(rev)

    standalone_payload: dict[str, object] = {
        "market": r.market.value,
        "report_date": r.report_date.isoformat(),
        "revenue_k": r.revenue_k,
        "prior_month_revenue_k": r.prior_month_revenue_k,
        "prior_year_revenue_k": r.prior_year_revenue_k,
        "mom_pct": str(r.mom_pct) if r.mom_pct is not None else None,
        "yoy_pct": str(r.yoy_pct) if r.yoy_pct is not None else None,
        "ytd_revenue_k": r.ytd_revenue_k,
        "ytd_yoy_pct": str(r.ytd_yoy_pct) if r.ytd_yoy_pct is not None else None,
        "revision_no": rev.revision_no,
        "is_lny_window": rev.is_lny_window,
        "source_origin": r.source_origin.value,
        "observed_at_precision": r.observed_at_precision.value,
    }

    bundles: list[SignalBundle] = [
        SignalBundle(
            signal=CrossMarketSignal(
                source_doc_id=_build_source_doc_id(rev, SignalKind.MONTHLY_REVENUE),
                revenue_row_id=rev.id,
                report_type=SignalKind.MONTHLY_REVENUE,
                source_ticker=r.company_code,
                source_name=r.company_name,
                title=f"{r.company_name} ({r.company_code}) {period_iso} Monthly Revenue",
                source_url=source_url,
                published_at=r.observed_at,
                as_of_period=r.period_month,
                english_summary=standalone_summary,
                tags=standalone_tags,
                payload=standalone_payload,
            ),
            links=_build_signal_links(
                entity_links=active_links,
                yoy_pct=r.yoy_pct,
                force_neutral=rev.is_lny_window,
                policy=resolved_policy,
                evidence_quote=standalone_evidence,
            ),
        )
    ]

    if rev.is_lny_clean_ytd and r.ytd_revenue_k is not None:
        combined_tags = tuple([*common_tags, "lny_combined_clean"])
        combined_evidence = (
            f"{r.market.value} {r.company_code} {r.period_month.year:04d}-01..02 combined "
            f"revenue {_fmt_ntd_k(r.ytd_revenue_k)} (YTD YoY {_fmt_pct(r.ytd_yoy_pct)})"
        )
        combined_summary = (
            f"{r.company_name} ({r.company_code}, {r.market.value}) reported Lunar New Year "
            f"denoised Jan-Feb {r.period_month.year:04d} combined revenue of "
            f"{_fmt_ntd_k(r.ytd_revenue_k)} vs prior-year {_fmt_ntd_k(r.prior_year_ytd_revenue_k)} "
            f"(YoY {_fmt_pct(r.ytd_yoy_pct)})."
        )
        combined_payload = {
            **standalone_payload,
            "combined_window": f"{r.period_month.year:04d}-01..02",
            "prior_year_ytd_revenue_k": r.prior_year_ytd_revenue_k,
        }
        bundles.append(
            SignalBundle(
                signal=CrossMarketSignal(
                    source_doc_id=_build_source_doc_id(rev, SignalKind.LNY_COMBINED_JAN_FEB),
                    revenue_row_id=rev.id,
                    report_type=SignalKind.LNY_COMBINED_JAN_FEB,
                    source_ticker=r.company_code,
                    source_name=r.company_name,
                    title=(
                        f"{r.company_name} ({r.company_code}) "
                        f"{r.period_month.year:04d} Jan-Feb Combined Revenue (LNY Denoised)"
                    ),
                    source_url=source_url,
                    published_at=r.observed_at,
                    as_of_period=r.period_month,
                    english_summary=combined_summary,
                    tags=combined_tags,
                    payload=combined_payload,
                ),
                links=_build_signal_links(
                    entity_links=active_links,
                    yoy_pct=r.ytd_yoy_pct,
                    force_neutral=False,
                    policy=resolved_policy,
                    evidence_quote=combined_evidence,
                ),
            )
        )

    return tuple(bundles)
