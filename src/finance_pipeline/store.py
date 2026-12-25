from __future__ import annotations

import argparse
import json
from collections import defaultdict
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Generic, LiteralString, TypeVar, cast

import psycopg
from psycopg import Connection, Cursor
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.domain import (
    AdrEntityLink,
    CrossMarketSignal,
    EntityLink,
    ImpactDirection,
    LinkKind,
    Market,
    MarketIngestionResult,
    MonthlyRevenue,
    ObservedAtPrecision,
    Polarity,
    RawParseResult,
    RevenueQuery,
    RevenueRevision,
    Sha256Hex,
    SignalBundle,
    SignalKind,
    SignalPolicy,
    SignalQuery,
    SignalUsLink,
    SignalView,
    SourceOrigin,
    SupplyChainEntityLink,
    TwCode,
    UsTicker,
    YearMonth,
    build_signals_for_revenue,
    load_entity_links_seed,
    parse_tw_code,
    parse_us_ticker,
)

DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent / "db" / "schema.sql"

_UPSERT_ENTITY_LINK_SQL = """
INSERT INTO tw_us_entity_links (
    tw_code,
    tw_name,
    us_ticker,
    link_kind,
    polarity,
    confidence,
    relationship,
    adr_exchange,
    adr_ratio,
    active,
    updated_at
)
VALUES (
    %(tw_code)s,
    %(tw_name)s,
    %(us_ticker)s,
    %(link_kind)s,
    %(polarity)s,
    %(confidence)s,
    %(relationship)s,
    %(adr_exchange)s,
    %(adr_ratio)s,
    %(active)s,
    NOW()
)
ON CONFLICT (tw_code, us_ticker) DO UPDATE SET
    tw_name = EXCLUDED.tw_name,
    link_kind = EXCLUDED.link_kind,
    polarity = EXCLUDED.polarity,
    confidence = EXCLUDED.confidence,
    relationship = EXCLUDED.relationship,
    adr_exchange = EXCLUDED.adr_exchange,
    adr_ratio = EXCLUDED.adr_ratio,
    active = EXCLUDED.active,
    updated_at = NOW();
"""

_UPSERT_SNAPSHOT_SQL = """
INSERT INTO raw_revenue_snapshots (
    market,
    source_origin,
    source_url,
    report_date_max,
    observed_at,
    observed_at_precision,
    last_seen_at,
    payload_sha256,
    row_count,
    payload
)
VALUES (
    %(market)s,
    %(source_origin)s,
    %(source_url)s,
    %(report_date_max)s,
    %(observed_at)s,
    %(observed_at_precision)s,
    %(last_seen_at)s,
    %(payload_sha256)s,
    %(row_count)s,
    %(payload)s::jsonb
)
ON CONFLICT (market, source_origin, payload_sha256) DO UPDATE SET
    last_seen_at = GREATEST(raw_revenue_snapshots.last_seen_at, EXCLUDED.last_seen_at)
RETURNING id, (xmax = 0) AS inserted;
"""

_SELECT_COVERING_REV_SQL = """
SELECT id, content_sha256, lower(valid_period) AS valid_from
FROM tw_monthly_revenue
WHERE market = %(market)s
  AND company_code = %(company_code)s
  AND period_month = %(period_month)s
  AND valid_period @> %(observed_at)s::timestamptz
LIMIT 1;
"""

_SELECT_NEXT_REV_SQL = """
SELECT lower(valid_period) AS next_valid_from
FROM tw_monthly_revenue
WHERE market = %(market)s
  AND company_code = %(company_code)s
  AND period_month = %(period_month)s
  AND lower(valid_period) > %(observed_at)s::timestamptz
ORDER BY lower(valid_period) ASC
LIMIT 1;
"""

_CLOSE_REV_RANGE_SQL = """
UPDATE tw_monthly_revenue
SET valid_period = tstzrange(lower(valid_period), %(observed_at)s::timestamptz, '[)')
WHERE id = %(id)s;
"""

_INSERT_REV_SQL = """
INSERT INTO tw_monthly_revenue (
    snapshot_id,
    market,
    company_code,
    company_name,
    industry,
    period_month,
    report_date,
    source_origin,
    observed_at_precision,
    valid_period,
    revenue_k,
    prior_month_revenue_k,
    prior_year_revenue_k,
    mom_pct,
    yoy_pct,
    ytd_revenue_k,
    prior_year_ytd_revenue_k,
    ytd_yoy_pct,
    remarks,
    content_sha256
)
VALUES (
    %(snapshot_id)s,
    %(market)s,
    %(company_code)s,
    %(company_name)s,
    %(industry)s,
    %(period_month)s,
    %(report_date)s,
    %(source_origin)s,
    %(observed_at_precision)s,
    tstzrange(%(observed_at)s::timestamptz, %(superseded_at)s::timestamptz, '[)'),
    %(revenue_k)s,
    %(prior_month_revenue_k)s,
    %(prior_year_revenue_k)s,
    %(mom_pct)s,
    %(yoy_pct)s,
    %(ytd_revenue_k)s,
    %(prior_year_ytd_revenue_k)s,
    %(ytd_yoy_pct)s,
    %(remarks)s,
    %(content_sha256)s
)
RETURNING id;
"""

_SELECT_HISTORY_BY_ID_SQL = """
SELECT * FROM v_tw_revenue_history WHERE id = %(id)s;
"""

_UPSERT_SIGNAL_SQL = """
INSERT INTO cross_market_signals (
    source_market,
    source_doc_id,
    revenue_row_id,
    report_type,
    source_ticker,
    source_name,
    title,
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
    %(revenue_row_id)s,
    %(report_type)s,
    %(source_ticker)s,
    %(source_name)s,
    %(title)s,
    %(source_url)s,
    %(published_at)s,
    %(as_of_period)s,
    %(english_summary)s,
    %(tags)s,
    %(payload)s,
    NOW()
)
-- Signals are immutable envelopes; conflict keeps the original content and returns its id.
ON CONFLICT (source_market, source_doc_id) DO UPDATE SET
    source_market = EXCLUDED.source_market
RETURNING id;
"""

_UPSERT_SIGNAL_LINK_SQL = """
INSERT INTO signal_us_links (
    signal_id,
    entity_link_id,
    us_ticker,
    mapping_type,
    confidence,
    impact_direction,
    relationship,
    evidence_quote,
    updated_at
)
VALUES (
    %(signal_id)s,
    %(entity_link_id)s,
    %(us_ticker)s,
    %(mapping_type)s,
    %(confidence)s,
    %(impact_direction)s,
    %(relationship)s,
    %(evidence_quote)s,
    NOW()
)
ON CONFLICT (signal_id, us_ticker) DO UPDATE SET
    entity_link_id = EXCLUDED.entity_link_id,
    mapping_type = EXCLUDED.mapping_type,
    confidence = EXCLUDED.confidence,
    impact_direction = EXCLUDED.impact_direction,
    relationship = EXCLUDED.relationship,
    evidence_quote = EXCLUDED.evidence_quote,
    updated_at = NOW();
"""

_UPSERT_QUARANTINE_SQL = """
INSERT INTO signal_quarantine (
    snapshot_id,
    source_market,
    market,
    source_doc_id,
    source_url,
    reason,
    raw_row,
    quarantined_at
)
VALUES (
    %(snapshot_id)s,
    'TW',
    %(market)s,
    %(source_doc_id)s,
    %(source_url)s,
    %(reason)s,
    %(raw_row)s::jsonb,
    NOW()
)
ON CONFLICT (source_market, source_doc_id) DO UPDATE SET
    snapshot_id = EXCLUDED.snapshot_id,
    reason = EXCLUDED.reason,
    quarantined_at = NOW();
"""


def _row_to_entity_link(row: dict[str, Any]) -> EntityLink:
    link_kind = LinkKind(str(row["link_kind"]))
    tw_code = TwCode(str(row["tw_code"]))
    us_ticker = UsTicker(str(row["us_ticker"]))
    if link_kind is LinkKind.ADR_1TO1:
        return AdrEntityLink(
            id=int(row["id"]),
            tw_code=tw_code,
            tw_name=str(row["tw_name"]),
            us_ticker=us_ticker,
            relationship=str(row["relationship"]),
            adr_exchange=str(row["adr_exchange"]),
            adr_ratio=str(row["adr_ratio"]),
            active=bool(row["active"]),
        )
    return SupplyChainEntityLink(
        id=int(row["id"]),
        tw_code=tw_code,
        tw_name=str(row["tw_name"]),
        us_ticker=us_ticker,
        link_kind=link_kind,
        polarity=Polarity(str(row["polarity"])),
        confidence=float(row["confidence"]),
        relationship=str(row["relationship"]),
        active=bool(row["active"]),
    )


def _row_to_revenue_revision(row: dict[str, Any]) -> RevenueRevision:
    period_date = cast(date, row["period_month"])
    revenue = MonthlyRevenue(
        market=Market(str(row["market"])),
        company_code=TwCode(str(row["company_code"])),
        company_name=str(row["company_name"]),
        industry=str(row["industry"]) if row["industry"] is not None else None,
        period_month=YearMonth(period_date.year, period_date.month),
        report_date=cast(date, row["report_date"]),
        source_origin=SourceOrigin(str(row["source_origin"])),
        observed_at_precision=ObservedAtPrecision(str(row["observed_at_precision"])),
        observed_at=cast(datetime, row["observed_at"]),
        revenue_k=int(row["revenue_k"]) if row["revenue_k"] is not None else None,
        prior_month_revenue_k=(
            int(row["prior_month_revenue_k"]) if row["prior_month_revenue_k"] is not None else None
        ),
        prior_year_revenue_k=(
            int(row["prior_year_revenue_k"]) if row["prior_year_revenue_k"] is not None else None
        ),
        mom_pct=Decimal(str(row["mom_pct"])) if row["mom_pct"] is not None else None,
        yoy_pct=Decimal(str(row["yoy_pct"])) if row["yoy_pct"] is not None else None,
        ytd_revenue_k=int(row["ytd_revenue_k"]) if row["ytd_revenue_k"] is not None else None,
        prior_year_ytd_revenue_k=(
            int(row["prior_year_ytd_revenue_k"])
            if row["prior_year_ytd_revenue_k"] is not None
            else None
        ),
        ytd_yoy_pct=Decimal(str(row["ytd_yoy_pct"])) if row["ytd_yoy_pct"] is not None else None,
        remarks=str(row["remarks"]) if row["remarks"] is not None else None,
        content_sha256=Sha256Hex(str(row["content_sha256"])),
    )
    return RevenueRevision(
        id=int(row["id"]),
        snapshot_id=int(row["snapshot_id"]),
        revenue=revenue,
        superseded_at=cast(datetime | None, row["superseded_at"]),
        is_current=bool(row["is_current"]),
        revision_no=int(row["revision_no"]),
        prior_revision_revenue_k=(
            int(row["prior_revision_revenue_k"])
            if row["prior_revision_revenue_k"] is not None
            else None
        ),
    )


_QueryT = TypeVar("_QueryT")


@dataclass(frozen=True, slots=True)
class _SqlFilterSpec(Generic[_QueryT]):
    clause: str
    extract: Callable[[_QueryT], Any]
    param_name: str | None = None


def _opt_month_date(period: YearMonth | None) -> date | None:
    return period.to_date() if period is not None else None


def _apply_sql_filters(
    query: _QueryT,
    specs: Sequence[_SqlFilterSpec[_QueryT]],
    *,
    base_clauses: Sequence[str] = (),
    base_params: dict[str, Any] | None = None,
) -> tuple[list[str], dict[str, Any]]:
    where_clauses = list(base_clauses)
    params = dict(base_params) if base_params else {}
    for spec in specs:
        value = spec.extract(query)
        if not value:
            continue
        where_clauses.append(spec.clause)
        if spec.param_name is not None:
            params[spec.param_name] = value
    return where_clauses, params


_REVENUE_FILTER_SPECS: tuple[_SqlFilterSpec[RevenueQuery], ...] = (
    _SqlFilterSpec(
        "h.company_code = ANY(%(codes)s)",
        lambda q: [str(c) for c in q.company_codes],
        "codes",
    ),
    _SqlFilterSpec(
        "h.market = ANY(%(markets)s)",
        lambda q: [m.value for m in q.markets],
        "markets",
    ),
    _SqlFilterSpec(
        "h.period_month >= %(period_start)s",
        lambda q: _opt_month_date(q.period_start),
        "period_start",
    ),
    _SqlFilterSpec(
        "h.period_month <= %(period_end)s",
        lambda q: _opt_month_date(q.period_end),
        "period_end",
    ),
    _SqlFilterSpec(
        "h.source_origin <> 'historical_backfill'",
        lambda q: q.exclude_backfill,
    ),
    _SqlFilterSpec(
        "h.valid_period @> %(as_of)s::timestamptz",
        lambda q: q.as_of,
        "as_of",
    ),
)

_SIGNAL_FILTER_SPECS: tuple[_SqlFilterSpec[SignalQuery], ...] = (
    _SqlFilterSpec("s.published_at <= %(as_of)s", lambda q: q.as_of, "as_of"),
    _SqlFilterSpec(
        "s.published_at >= %(since_published_at)s",
        lambda q: q.since_published_at,
        "since_published_at",
    ),
    _SqlFilterSpec(
        "s.source_ticker = ANY(%(tw_codes)s)",
        lambda q: [str(c) for c in q.tw_codes],
        "tw_codes",
    ),
    _SqlFilterSpec(
        "s.as_of_period = ANY(%(as_of_periods)s)",
        lambda q: [p.to_iso() for p in q.as_of_periods],
        "as_of_periods",
    ),
    _SqlFilterSpec(
        "s.report_type = ANY(%(report_types)s)",
        lambda q: [rt.value for rt in q.report_types],
        "report_types",
    ),
    _SqlFilterSpec("NOT ('lny_distorted' = ANY(s.tags))", lambda q: q.exclude_lny_distorted),
    _SqlFilterSpec("NOT ('historical_backfill' = ANY(s.tags))", lambda q: q.exclude_backfill),
)

_SIGNAL_LINK_FILTER_SPECS: tuple[_SqlFilterSpec[SignalQuery], ...] = (
    _SqlFilterSpec(
        "l.us_ticker = ANY(%(us_tickers)s)",
        lambda q: [str(t) for t in q.us_tickers],
        "us_tickers",
    ),
    _SqlFilterSpec(
        "l.impact_direction = ANY(%(impact_directions)s)",
        lambda q: [d.value for d in q.impact_directions],
        "impact_directions",
    ),
)


def _build_revenue_where_clauses(query: RevenueQuery) -> tuple[list[str], dict[str, Any]]:
    return _apply_sql_filters(
        query,
        _REVENUE_FILTER_SPECS,
        base_params={"limit": query.limit},
    )


def _build_revenue_query_sql(
    query: RevenueQuery, where_clauses: Sequence[str]
) -> LiteralString:
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    if query.as_of is not None:
        return cast(
            LiteralString,
            f"""
            SELECT DISTINCT ON (h.company_code, h.period_month) h.*
            FROM v_tw_revenue_history h
            {where_sql}
            ORDER BY h.company_code, h.period_month DESC, (h.market = 'TWSE') DESC, h.observed_at DESC
            LIMIT %(limit)s;
            """,
        )
    if query.include_history:
        return cast(
            LiteralString,
            f"""
            SELECT h.*
            FROM v_tw_revenue_history h
            {where_sql}
            ORDER BY h.company_code, h.period_month DESC, h.observed_at ASC
            LIMIT %(limit)s;
            """,
        )
    return cast(
        LiteralString,
        f"""
        SELECT h.*
        FROM v_tw_revenue_current h
        {where_sql}
        ORDER BY h.period_month DESC, h.company_code ASC
        LIMIT %(limit)s;
        """,
    )


def _build_link_exists_clause(
    query: SignalQuery,
) -> tuple[str | None, dict[str, Any]]:
    if not (query.us_tickers or query.impact_directions or query.min_confidence > 0.0):
        return None, {}
    link_sub_clauses, link_params = _apply_sql_filters(
        query,
        _SIGNAL_LINK_FILTER_SPECS,
        base_clauses=("l.signal_id = s.id", "l.confidence >= %(min_confidence)s"),
    )
    clause = f"EXISTS (SELECT 1 FROM signal_us_links l WHERE {' AND '.join(link_sub_clauses)})"
    return clause, link_params


def _collect_signal_where_clauses(
    query: SignalQuery,
) -> tuple[list[str], dict[str, Any]]:
    where_clauses, params = _apply_sql_filters(
        query,
        _SIGNAL_FILTER_SPECS,
        base_clauses=("s.source_market = 'TW'",),
        base_params={
            "limit": query.limit,
            "min_confidence": query.min_confidence,
        },
    )
    link_exists, link_params = _build_link_exists_clause(query)
    if link_exists is not None:
        where_clauses.append(link_exists)
        params.update(link_params)
    return where_clauses, params


class SignalStore:
    """Deep PostgreSQL persistence and Point-in-Time query facade (PgBouncer-safe)."""

    def __init__(
        self,
        database_url: str,
        *,
        schema_path: Path | None = None,
        policy: SignalPolicy | None = None,
        read_only: bool = False,
    ) -> None:
        self._database_url = database_url
        self._schema_path = schema_path or DEFAULT_SCHEMA_PATH
        self._policy = policy or SignalPolicy()
        self._read_only = read_only

    @classmethod
    def from_settings(
        cls,
        settings: Settings | None = None,
        *,
        read_only: bool = False,
    ) -> SignalStore:
        resolved = settings or get_settings()
        return cls(
            resolved.database_url,
            policy=SignalPolicy(yoy_neutral_deadband_pct=resolved.yoy_neutral_deadband_pct),
            read_only=read_only,
        )

    def _guard_write(self) -> None:
        if self._read_only:
            raise PermissionError("SignalStore is configured read_only=True")

    @contextmanager
    def _connect(self) -> Iterator[Connection[Any]]:
        kwargs: dict[str, Any] = {"prepare_threshold": None}
        if self._read_only:
            kwargs["options"] = "-c default_transaction_read_only=on"
        with psycopg.connect(self._database_url, **kwargs) as conn:
            yield conn

    def ensure_schema(self) -> None:
        self._guard_write()
        ddl = cast(LiteralString, self._schema_path.read_text(encoding="utf-8"))
        with (
            psycopg.connect(self._database_url, autocommit=True, prepare_threshold=None) as conn,
            conn.cursor() as cur,
        ):
            cur.execute(ddl)

    def sync_entity_links(self, links: Sequence[EntityLink]) -> int:
        """Upsert entity links and deactivate pairs absent from `links`."""
        self._guard_write()
        seen_pairs: set[tuple[str, str]] = set()
        for link in links:
            pair = (str(link.tw_code), str(link.us_ticker))
            if pair in seen_pairs:
                raise ValueError(f"Duplicate entity link pair: {pair}")
            seen_pairs.add(pair)

        with self._connect() as conn, conn.cursor() as cur:
            pair_keys = [f"{tw}:{us}" for tw, us in seen_pairs]
            cur.execute(
                """
                UPDATE tw_us_entity_links
                SET active = FALSE, updated_at = NOW()
                WHERE active = TRUE
                  AND (tw_code || ':' || us_ticker) <> ALL(%(pair_keys)s);
                """,
                {"pair_keys": pair_keys},
            )
            for link in links:
                cur.execute(
                    _UPSERT_ENTITY_LINK_SQL,
                    {
                        "tw_code": str(link.tw_code),
                        "tw_name": link.tw_name,
                        "us_ticker": str(link.us_ticker),
                        "link_kind": link.link_kind.value,
                        "polarity": link.polarity.value,
                        "confidence": link.confidence,
                        "relationship": link.relationship,
                        "adr_exchange": (
                            link.adr_exchange if isinstance(link, AdrEntityLink) else None
                        ),
                        "adr_ratio": link.adr_ratio if isinstance(link, AdrEntityLink) else None,
                        "active": link.active,
                    },
                )
            conn.commit()
        return sum(1 for link in links if link.active)

    def _load_active_entity_links(
        self, cur: Cursor[dict[str, Any]]
    ) -> dict[TwCode, list[EntityLink]]:
        cur.execute("SELECT * FROM tw_us_entity_links WHERE active = TRUE ORDER BY id;")
        by_code: dict[TwCode, list[EntityLink]] = defaultdict(list)
        for row in cur.fetchall():
            link = _row_to_entity_link(row)
            by_code[link.tw_code].append(link)
        return by_code

    def _persist_bundles(
        self,
        cur: Cursor[dict[str, Any]],
        bundles: Sequence[SignalBundle],
    ) -> tuple[int, int]:
        signals_written = 0
        links_written = 0
        for bundle in bundles:
            sig = bundle.signal
            cur.execute(
                _UPSERT_SIGNAL_SQL,
                {
                    "source_market": sig.source_market,
                    "source_doc_id": sig.source_doc_id,
                    "revenue_row_id": sig.revenue_row_id,
                    "report_type": sig.report_type.value,
                    "source_ticker": str(sig.source_ticker),
                    "source_name": sig.source_name,
                    "title": sig.title,
                    "source_url": sig.source_url,
                    "published_at": sig.published_at,
                    "as_of_period": sig.as_of_period.to_iso(),
                    "english_summary": sig.english_summary,
                    "tags": list(sig.tags),
                    "payload": Jsonb(sig.payload),
                },
            )
            returned = cur.fetchone()
            if returned is None:
                raise RuntimeError(f"Failed to upsert cross_market_signal {sig.source_doc_id}")
            signal_id = int(returned["id"])
            signals_written += 1

            for link in bundle.links:
                cur.execute(
                    _UPSERT_SIGNAL_LINK_SQL,
                    {
                        "signal_id": signal_id,
                        "entity_link_id": link.entity_link_id,
                        "us_ticker": str(link.us_ticker),
                        "mapping_type": link.mapping_type.value,
                        "confidence": link.confidence,
                        "impact_direction": link.impact_direction.value,
                        "relationship": link.relationship,
                        "evidence_quote": link.evidence_quote,
                    },
                )
                links_written += 1
        return signals_written, links_written

    def _upsert_revenue_record(
        self,
        cur: Cursor[dict[str, Any]],
        snapshot_id: int,
        rec: MonthlyRevenue,
    ) -> tuple[int, bool]:
        """Insert SCD2 revision if content changed; return `(revenue_row_id, inserted)`."""
        key_params = {
            "market": rec.market.value,
            "company_code": str(rec.company_code),
            "period_month": rec.period_month.to_date(),
            "observed_at": rec.observed_at,
        }
        cur.execute(_SELECT_COVERING_REV_SQL, key_params)
        covering = cur.fetchone()

        if covering is not None and str(covering["content_sha256"]) == str(rec.content_sha256):
            return int(covering["id"]), False

        if covering is not None:
            valid_from = cast(datetime, covering["valid_from"])
            if valid_from == rec.observed_at:
                raise ValueError(
                    f"Conflicting revenue content at identical timestamp {rec.observed_at.isoformat()} "
                    f"for {rec.market.value} {rec.company_code} {rec.period_month.to_iso()}"
                )
            cur.execute(
                _CLOSE_REV_RANGE_SQL,
                {"id": int(covering["id"]), "observed_at": rec.observed_at},
            )

        cur.execute(_SELECT_NEXT_REV_SQL, key_params)
        next_row = cur.fetchone()
        superseded_at = cast(datetime | None, next_row["next_valid_from"]) if next_row else None

        cur.execute(
            _INSERT_REV_SQL,
            {
                "snapshot_id": snapshot_id,
                "market": rec.market.value,
                "company_code": str(rec.company_code),
                "company_name": rec.company_name,
                "industry": rec.industry,
                "period_month": rec.period_month.to_date(),
                "report_date": rec.report_date,
                "source_origin": rec.source_origin.value,
                "observed_at_precision": rec.observed_at_precision.value,
                "observed_at": rec.observed_at,
                "superseded_at": superseded_at,
                "revenue_k": rec.revenue_k,
                "prior_month_revenue_k": rec.prior_month_revenue_k,
                "prior_year_revenue_k": rec.prior_year_revenue_k,
                "mom_pct": rec.mom_pct,
                "yoy_pct": rec.yoy_pct,
                "ytd_revenue_k": rec.ytd_revenue_k,
                "prior_year_ytd_revenue_k": rec.prior_year_ytd_revenue_k,
                "ytd_yoy_pct": rec.ytd_yoy_pct,
                "remarks": rec.remarks,
                "content_sha256": str(rec.content_sha256),
            },
        )
        inserted_row = cur.fetchone()
        if inserted_row is None:
            raise RuntimeError(f"Failed to insert tw_monthly_revenue for {rec.company_code}")
        return int(inserted_row["id"]), True

    def _upsert_raw_snapshot(
        self,
        cur: Cursor[dict[str, Any]],
        parsed: RawParseResult,
    ) -> tuple[int, bool]:
        snap = parsed.snapshot
        cur.execute(
            _UPSERT_SNAPSHOT_SQL,
            {
                "market": snap.market.value,
                "source_origin": snap.source_origin.value,
                "source_url": snap.source_url,
                "report_date_max": parsed.report_date_max,
                "observed_at": snap.observed_at,
                "observed_at_precision": snap.observed_at_precision.value,
                "last_seen_at": snap.observed_at,
                "payload_sha256": str(snap.payload_sha256),
                "row_count": snap.row_count,
                "payload": snap.raw_payload_json,
            },
        )
        snap_row = cur.fetchone()
        if snap_row is None:
            raise RuntimeError("Failed to upsert raw_revenue_snapshots")
        return int(snap_row["id"]), bool(snap_row["inserted"])

    def _ingest_revenue_records(
        self,
        cur: Cursor[dict[str, Any]],
        snapshot_id: int,
        parsed: RawParseResult,
        *,
        force_reprocess: bool,
    ) -> tuple[int, int, int, int]:
        links_by_code = self._load_active_entity_links(cur)
        rows_inserted = 0
        rows_unchanged = 0
        signals_emitted = 0
        links_upserted = 0

        for rec in parsed.records:
            row_id, was_inserted = self._upsert_revenue_record(cur, snapshot_id, rec)
            if was_inserted:
                rows_inserted += 1
            else:
                rows_unchanged += 1

            entity_links = links_by_code.get(rec.company_code, ())
            if not (was_inserted or force_reprocess) or not entity_links:
                continue

            cur.execute(_SELECT_HISTORY_BY_ID_SQL, {"id": row_id})
            hist_row = cur.fetchone()
            if hist_row is None:
                continue
            rev = _row_to_revenue_revision(hist_row)
            bundles = build_signals_for_revenue(
                rev, entity_links, parsed.snapshot.source_url, policy=self._policy
            )
            s_cnt, l_cnt = self._persist_bundles(cur, bundles)
            signals_emitted += s_cnt
            links_upserted += l_cnt

        return rows_inserted, rows_unchanged, signals_emitted, links_upserted

    def _sync_quarantine_records(
        self,
        cur: Cursor[dict[str, Any]],
        snapshot_id: int,
        parsed: RawParseResult,
        *,
        force_reprocess: bool,
    ) -> int:
        for q in parsed.quarantined:
            cur.execute(
                _UPSERT_QUARANTINE_SQL,
                {
                    "snapshot_id": snapshot_id,
                    "market": q.market.value,
                    "source_doc_id": q.source_doc_id,
                    "source_url": q.source_url,
                    "reason": q.reason,
                    "raw_row": q.raw_row_json,
                },
            )

        if not force_reprocess or not parsed.parsed_quarantine_ids:
            return 0

        cur.execute(
            """
            DELETE FROM signal_quarantine
            WHERE source_market = 'TW'
              AND market = %(market)s
              AND source_doc_id = ANY(%(doc_ids)s);
            """,
            {
                "market": parsed.snapshot.market.value,
                "doc_ids": list(parsed.parsed_quarantine_ids),
            },
        )
        return cur.rowcount or 0

    def ingest_snapshot(
        self,
        parsed: RawParseResult,
        *,
        force_reprocess: bool = False,
    ) -> MarketIngestionResult:
        """Atomically persist raw snapshot, SCD2 revisions, signals, links, and quarantine."""
        self._guard_write()
        snap = parsed.snapshot
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%(lock_key)s));",
                {"lock_key": f"tw_revenue:{snap.market.value}"},
            )
            snapshot_id, snap_inserted = self._upsert_raw_snapshot(cur, parsed)
            if not snap_inserted and not force_reprocess:
                conn.commit()
                return MarketIngestionResult(
                    market=snap.market,
                    snapshot_skipped=True,
                    rows_parsed=len(parsed.records),
                    rows_inserted=0,
                    rows_unchanged=len(parsed.records),
                    signals_emitted=0,
                    links_upserted=0,
                    rows_quarantined=0,
                    quarantine_cleared=0,
                )

            rows_inserted, rows_unchanged, signals_emitted, links_upserted = (
                self._ingest_revenue_records(
                    cur, snapshot_id, parsed, force_reprocess=force_reprocess
                )
            )
            quarantine_cleared = self._sync_quarantine_records(
                cur, snapshot_id, parsed, force_reprocess=force_reprocess
            )
            conn.commit()
            return MarketIngestionResult(
                market=snap.market,
                snapshot_skipped=False,
                rows_parsed=len(parsed.records),
                rows_inserted=rows_inserted,
                rows_unchanged=rows_unchanged,
                signals_emitted=signals_emitted,
                links_upserted=links_upserted,
                rows_quarantined=len(parsed.quarantined),
                quarantine_cleared=quarantine_cleared,
            )

    def relink_signals(self, *, since_period: YearMonth | None = None) -> int:
        """Refresh signal_us_links and emit missing signals for active entity links."""
        self._guard_write()
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            links_by_code = self._load_active_entity_links(cur)
            if not links_by_code:
                return 0

            params: dict[str, Any] = {"codes": [str(c) for c in links_by_code]}
            where_clauses = ["h.company_code = ANY(%(codes)s)"]
            if since_period is not None:
                where_clauses.append("h.period_month >= %(since_period)s")
                params["since_period"] = since_period.to_date()

            sql = cast(
                LiteralString,
                f"""
                SELECT h.*, s.source_url
                FROM v_tw_revenue_history h
                JOIN raw_revenue_snapshots s ON s.id = h.snapshot_id
                WHERE {' AND '.join(where_clauses)}
                ORDER BY h.period_month ASC, h.observed_at ASC;
                """,
            )
            cur.execute(sql, params)
            total_links = 0
            for row in cur.fetchall():
                rev = _row_to_revenue_revision(row)
                entity_links = links_by_code.get(rev.revenue.company_code, [])
                bundles = build_signals_for_revenue(
                    rev, entity_links, str(row["source_url"]), policy=self._policy
                )
                _, l_cnt = self._persist_bundles(cur, bundles)
                total_links += l_cnt
            conn.commit()
            return total_links

    def get_revenue(self, query: RevenueQuery) -> list[RevenueRevision]:
        """Query current, historical, or exact Point-in-Time canonical revenue."""
        where_clauses, params = _build_revenue_where_clauses(query)
        sql = _build_revenue_query_sql(query, where_clauses)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return [_row_to_revenue_revision(row) for row in cur.fetchall()]

    def _build_signal_query_sql(
        self, query: SignalQuery
    ) -> tuple[LiteralString, dict[str, Any]]:
        where_clauses, params = _collect_signal_where_clauses(query)
        where_sql = " AND ".join(where_clauses)
        if query.dedupe_revisions:
            sql = cast(
                LiteralString,
                f"""
                SELECT * FROM (
                    SELECT DISTINCT ON (s.source_ticker, s.as_of_period, s.report_type) s.*
                    FROM cross_market_signals s
                    WHERE {where_sql}
                    ORDER BY s.source_ticker, s.as_of_period, s.report_type, s.published_at DESC
                ) deduped
                ORDER BY deduped.published_at DESC, deduped.id DESC
                LIMIT %(limit)s;
                """,
            )
            return sql, params

        sql = cast(
            LiteralString,
            f"""
            SELECT s.*
            FROM cross_market_signals s
            WHERE {where_sql}
            ORDER BY s.published_at DESC, s.id DESC
            LIMIT %(limit)s;
            """,
        )
        return sql, params

    def _hydrate_signal_views(
        self,
        cur: Cursor[dict[str, Any]],
        signal_rows: list[dict[str, Any]],
        query: SignalQuery,
    ) -> list[SignalView]:
        if not signal_rows:
            return []

        signal_ids = [int(r["id"]) for r in signal_rows]
        link_where = ["signal_id = ANY(%(signal_ids)s)", "confidence >= %(min_confidence)s"]
        link_params: dict[str, Any] = {
            "signal_ids": signal_ids,
            "min_confidence": query.min_confidence,
        }
        if query.us_tickers:
            link_where.append("us_ticker = ANY(%(us_tickers)s)")
            link_params["us_tickers"] = [str(t) for t in query.us_tickers]
        if query.impact_directions:
            link_where.append("impact_direction = ANY(%(impact_directions)s)")
            link_params["impact_directions"] = [d.value for d in query.impact_directions]

        cur.execute(
            cast(
                LiteralString,
                f"""
                SELECT * FROM signal_us_links
                WHERE {' AND '.join(link_where)}
                ORDER BY confidence DESC, us_ticker ASC;
                """,
            ),
            link_params,
        )
        links_by_sig: dict[int, list[SignalUsLink]] = defaultdict(list)
        for lrow in cur.fetchall():
            links_by_sig[int(lrow["signal_id"])].append(
                SignalUsLink(
                    us_ticker=UsTicker(str(lrow["us_ticker"])),
                    mapping_type=LinkKind(str(lrow["mapping_type"])),
                    confidence=float(lrow["confidence"]),
                    impact_direction=ImpactDirection(str(lrow["impact_direction"])),
                    relationship=str(lrow["relationship"]),
                    evidence_quote=str(lrow["evidence_quote"]),
                    entity_link_id=(
                        int(lrow["entity_link_id"])
                        if lrow["entity_link_id"] is not None
                        else None
                    ),
                )
            )

        return [
            SignalView(
                signal_id=int(srow["id"]),
                signal=CrossMarketSignal(
                    source_doc_id=str(srow["source_doc_id"]),
                    revenue_row_id=int(srow["revenue_row_id"]),
                    report_type=SignalKind(str(srow["report_type"])),
                    source_ticker=TwCode(str(srow["source_ticker"])),
                    source_name=str(srow["source_name"]),
                    title=str(srow["title"]),
                    source_url=str(srow["source_url"]),
                    published_at=cast(datetime, srow["published_at"]),
                    as_of_period=YearMonth.from_iso(str(srow["as_of_period"])),
                    english_summary=str(srow["english_summary"]),
                    tags=tuple(str(t) for t in (srow["tags"] or ())),
                    payload=dict(srow["payload"] or {}),
                ),
                links=tuple(links_by_sig.get(int(srow["id"]), ())),
            )
            for srow in signal_rows
        ]

    def get_signals(self, query: SignalQuery) -> list[SignalView]:
        """Look-ahead-safe cross-market US ticker signal query."""
        select_signals_sql, params = self._build_signal_query_sql(query)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(select_signals_sql, params)
            return self._hydrate_signal_views(cur, cur.fetchall(), query)

    def get_latest_tw_freshness(
        self, *, as_of: datetime | None = None
    ) -> tuple[YearMonth | None, datetime | None]:
        """Return `(latest_period_month, latest_observed_at)` across `tw_monthly_revenue`."""
        where_sql = "WHERE lower(valid_period) <= %(as_of)s" if as_of is not None else ""
        params: dict[str, Any] = {"as_of": as_of} if as_of is not None else {}
        sql = cast(
            LiteralString,
            f"""
            SELECT
                MAX(period_month) AS latest_period,
                MAX(lower(valid_period)) AS latest_observed_at
            FROM tw_monthly_revenue
            {where_sql};
            """,
        )
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            if row is None:
                return None, None
            latest_date = cast(date | None, row["latest_period"])
            latest_period = (
                YearMonth(latest_date.year, latest_date.month) if latest_date is not None else None
            )
            return latest_period, cast(datetime | None, row["latest_observed_at"])


def seed_main() -> None:
    """CLI entrypoint (`tw-seed-links`): apply schema and sync TW-US entity links seed."""
    parser = argparse.ArgumentParser(description="Apply Postgres schema and sync TW-US entity links.")
    parser.add_argument("--seed-path", type=Path, default=None)
    parser.add_argument("--relink-since", type=str, default=None, help="Optional YYYY-MM to relink.")
    args = parser.parse_args()

    settings = get_settings()
    store = SignalStore.from_settings(settings)
    store.ensure_schema()
    seed_path = args.seed_path or settings.resolved_entity_links_seed_path()
    links = load_entity_links_seed(seed_path)
    synced = store.sync_entity_links(links)
    relinked = 0
    if args.relink_since is not None:
        relinked = store.relink_signals(since_period=YearMonth.from_iso(args.relink_since))
    print(json.dumps({"active_links_synced": synced, "signal_links_relinked": relinked}, indent=2))


def _parse_as_of_arg(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    if len(raw) == 10:
        return datetime.fromisoformat(f"{raw}T23:59:59+00:00")
    dt = datetime.fromisoformat(raw)
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def query_main() -> None:
    """CLI entrypoint (`tw-query`): query look-ahead-safe cross-market US signals."""
    parser = argparse.ArgumentParser(description="Query TWSE/TPEx cross-market US signals.")
    parser.add_argument("--us-ticker", action="append", default=[], help="Filter by US ticker.")
    parser.add_argument("--tw-code", action="append", default=[], help="Filter by TW company code.")
    parser.add_argument("--as-of", type=str, default=None, help="ISO date/datetime cutoff (UTC).")
    parser.add_argument("--include-lny-distorted", action="store_true")
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args()

    store = SignalStore.from_settings()
    views = store.get_signals(
        SignalQuery(
            as_of=_parse_as_of_arg(args.as_of),
            us_tickers=tuple(parse_us_ticker(t) for t in args.us_ticker),
            tw_codes=tuple(parse_tw_code(c) for c in args.tw_code),
            exclude_lny_distorted=not args.include_lny_distorted,
            limit=args.limit,
        )
    )
    if args.as_json:
        payload = [
            {
                "signal_id": v.signal_id,
                "source_doc_id": v.signal.source_doc_id,
                "report_type": v.signal.report_type.value,
                "source_ticker": str(v.signal.source_ticker),
                "source_name": v.signal.source_name,
                "as_of_period": v.signal.as_of_period.to_iso(),
                "published_at": v.signal.published_at.isoformat(),
                "english_summary": v.signal.english_summary,
                "tags": list(v.signal.tags),
                "links": [
                    {
                        "us_ticker": str(link.us_ticker),
                        "mapping_type": link.mapping_type.value,
                        "impact_direction": link.impact_direction.value,
                        "confidence": link.confidence,
                        "relationship": link.relationship,
                    }
                    for link in v.links
                ],
            }
            for v in views
        ]
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return

    for v in views:
        link_str = ", ".join(
            f"{link.us_ticker}:{link.impact_direction.value}({link.mapping_type.value})"
            for link in v.links
        )
        print(
            f"[{v.signal.as_of_period.to_iso()} | pub {v.signal.published_at.date().isoformat()}] "
            f"{v.signal.title} -> {link_str}"
        )
