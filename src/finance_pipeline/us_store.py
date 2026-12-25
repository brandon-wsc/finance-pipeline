from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, LiteralString, cast

import psycopg
from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.domain import Sha256Hex, TwCode, UsTicker
from finance_pipeline.store import DEFAULT_SCHEMA_PATH
from finance_pipeline.us_domain import (
    AccessionNumber,
    BarUpsertResult,
    TrackedUsEquity,
    UniverseGroup,
    UsDailyBar,
    UsFundamentalsSnapshot,
    UsSecFiling,
    effective_us_trade_date,
)

_UPSERT_US_BAR_SQL = """
INSERT INTO us_daily_bars (
    us_ticker,
    trade_date,
    open_usd,
    high_usd,
    low_usd,
    close_usd,
    volume,
    vwap_usd,
    trade_count,
    currency,
    feed,
    adjustment,
    source,
    observed_at,
    content_sha256,
    updated_at
)
VALUES (
    %(us_ticker)s,
    %(trade_date)s,
    %(open_usd)s,
    %(high_usd)s,
    %(low_usd)s,
    %(close_usd)s,
    %(volume)s,
    %(vwap_usd)s,
    %(trade_count)s,
    %(currency)s,
    %(feed)s,
    %(adjustment)s,
    'alpaca',
    %(observed_at)s,
    %(content_sha256)s,
    NOW()
)
ON CONFLICT (us_ticker, trade_date) DO UPDATE SET
    open_usd = EXCLUDED.open_usd,
    high_usd = EXCLUDED.high_usd,
    low_usd = EXCLUDED.low_usd,
    close_usd = EXCLUDED.close_usd,
    volume = EXCLUDED.volume,
    vwap_usd = EXCLUDED.vwap_usd,
    trade_count = EXCLUDED.trade_count,
    feed = EXCLUDED.feed,
    adjustment = EXCLUDED.adjustment,
    content_sha256 = EXCLUDED.content_sha256,
    updated_at = NOW()
WHERE us_daily_bars.content_sha256 IS DISTINCT FROM EXCLUDED.content_sha256
RETURNING (xmax = 0 OR us_daily_bars.content_sha256 = EXCLUDED.content_sha256) AS written;
"""

_UPSERT_US_FUNDAMENTALS_SQL = """
INSERT INTO us_fundamentals_snapshots (
    us_ticker,
    source,
    currency,
    observed_at,
    last_seen_at,
    market_cap_usd_m,
    pe_ttm,
    eps_ttm_usd,
    week52_high_usd,
    week52_low_usd,
    week52_high_date,
    week52_low_date,
    revenue_growth_ttm_yoy_pct,
    gross_margin_ttm_pct,
    operating_margin_ttm_pct,
    roe_ttm_pct,
    beta,
    dividend_yield_annual_pct,
    content_sha256,
    raw_metrics
)
VALUES (
    %(us_ticker)s,
    %(source)s,
    %(currency)s,
    %(observed_at)s,
    %(last_seen_at)s,
    %(market_cap_usd_m)s,
    %(pe_ttm)s,
    %(eps_ttm_usd)s,
    %(week52_high_usd)s,
    %(week52_low_usd)s,
    %(week52_high_date)s,
    %(week52_low_date)s,
    %(revenue_growth_ttm_yoy_pct)s,
    %(gross_margin_ttm_pct)s,
    %(operating_margin_ttm_pct)s,
    %(roe_ttm_pct)s,
    %(beta)s,
    %(dividend_yield_annual_pct)s,
    %(content_sha256)s,
    %(raw_metrics)s
)
ON CONFLICT (us_ticker, content_sha256) DO UPDATE SET
    last_seen_at = GREATEST(us_fundamentals_snapshots.last_seen_at, EXCLUDED.last_seen_at)
RETURNING (xmax = 0) AS inserted;
"""

_UPSERT_US_FILING_SQL = """
INSERT INTO us_sec_filings (
    us_ticker,
    access_number,
    cik,
    form,
    filed_date,
    accepted_at,
    report_url,
    filing_url,
    source,
    observed_at,
    last_seen_at
)
VALUES (
    %(us_ticker)s,
    %(access_number)s,
    %(cik)s,
    %(form)s,
    %(filed_date)s,
    %(accepted_at)s,
    %(report_url)s,
    %(filing_url)s,
    %(source)s,
    %(observed_at)s,
    %(last_seen_at)s
)
ON CONFLICT (us_ticker, access_number) DO UPDATE SET
    cik = EXCLUDED.cik,
    form = EXCLUDED.form,
    filed_date = EXCLUDED.filed_date,
    accepted_at = EXCLUDED.accepted_at,
    report_url = EXCLUDED.report_url,
    filing_url = EXCLUDED.filing_url,
    last_seen_at = GREATEST(us_sec_filings.last_seen_at, EXCLUDED.last_seen_at);
"""


def _as_decimal_opt(value: Any) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(str(value))


def _row_to_bar(row: dict[str, Any]) -> UsDailyBar:
    return UsDailyBar(
        us_ticker=UsTicker(str(row["us_ticker"])),
        trade_date=cast(date, row["trade_date"]),
        open_usd=cast(Decimal, row["open_usd"]),
        high_usd=cast(Decimal, row["high_usd"]),
        low_usd=cast(Decimal, row["low_usd"]),
        close_usd=cast(Decimal, row["close_usd"]),
        volume=int(row["volume"]),
        vwap_usd=_as_decimal_opt(row["vwap_usd"]),
        trade_count=int(row["trade_count"]) if row["trade_count"] is not None else None,
        observed_at=cast(datetime, row["observed_at"]),
        content_sha256=Sha256Hex(str(row["content_sha256"])),
        feed=cast(Literal["iex", "sip"], str(row["feed"])),
        adjustment=cast(Literal["raw", "split", "dividend", "all"], str(row["adjustment"])),
    )


def _row_to_fundamentals(row: dict[str, Any]) -> UsFundamentalsSnapshot:
    return UsFundamentalsSnapshot(
        us_ticker=UsTicker(str(row["us_ticker"])),
        observed_at=cast(datetime, row["observed_at"]),
        market_cap_usd_m=_as_decimal_opt(row["market_cap_usd_m"]),
        pe_ttm=_as_decimal_opt(row["pe_ttm"]),
        eps_ttm_usd=_as_decimal_opt(row["eps_ttm_usd"]),
        week52_high_usd=_as_decimal_opt(row["week52_high_usd"]),
        week52_low_usd=_as_decimal_opt(row["week52_low_usd"]),
        week52_high_date=cast(date | None, row["week52_high_date"]),
        week52_low_date=cast(date | None, row["week52_low_date"]),
        revenue_growth_ttm_yoy_pct=_as_decimal_opt(row["revenue_growth_ttm_yoy_pct"]),
        gross_margin_ttm_pct=_as_decimal_opt(row["gross_margin_ttm_pct"]),
        operating_margin_ttm_pct=_as_decimal_opt(row["operating_margin_ttm_pct"]),
        roe_ttm_pct=_as_decimal_opt(row["roe_ttm_pct"]),
        beta=_as_decimal_opt(row["beta"]),
        dividend_yield_annual_pct=_as_decimal_opt(row["dividend_yield_annual_pct"]),
        content_sha256=Sha256Hex(str(row["content_sha256"])),
        raw_metrics=dict(row["raw_metrics"] or {}),
    )


def _row_to_filing(row: dict[str, Any]) -> UsSecFiling:
    return UsSecFiling(
        us_ticker=UsTicker(str(row["us_ticker"])),
        access_number=AccessionNumber(str(row["access_number"])),
        cik=str(row["cik"]),
        form=str(row["form"]),
        filed_date=cast(date, row["filed_date"]),
        accepted_at=cast(datetime, row["accepted_at"]),
        report_url=str(row["report_url"]),
        filing_url=str(row["filing_url"]),
        observed_at=cast(datetime, row["observed_at"]),
    )


class UsMarketStore:
    """PostgreSQL persistence & read queries for US market data.

    Ownership:
      - Reads `v_us_tracked_universe` (derived from `tw_us_entity_links`; never writes it).
      - Sole writer of `us_daily_bars`, `us_fundamentals_snapshots`, `us_sec_filings`.
    When `read_only=True`, opens connections with `default_transaction_read_only=on`.
    """

    def __init__(
        self,
        database_url: str,
        *,
        schema_path: Path | None = None,
        read_only: bool = False,
    ) -> None:
        self._database_url = database_url
        self._schema_path = schema_path or DEFAULT_SCHEMA_PATH
        self._read_only = read_only

    @classmethod
    def from_settings(
        cls,
        settings: Settings | None = None,
        *,
        read_only: bool = False,
    ) -> UsMarketStore:
        resolved = settings or get_settings()
        return cls(database_url=resolved.database_url, read_only=read_only)

    def _guard_write(self) -> None:
        if self._read_only:
            raise PermissionError("UsMarketStore is configured read_only=True")

    @contextmanager
    def _connect(self) -> Iterator[Connection[Any]]:
        kwargs: dict[str, Any] = {"prepare_threshold": None}
        if self._read_only:
            kwargs["options"] = "-c default_transaction_read_only=on"
        with psycopg.connect(self._database_url, **kwargs) as conn:
            yield conn

    def ensure_schema(self) -> None:
        self._guard_write()
        ddl = self._schema_path.read_text(encoding="utf-8")
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(cast(LiteralString, ddl))
            conn.commit()

    # --- Universe & Watermark Reads ---

    def list_tracked_universe(
        self, *, group: UniverseGroup | None = None
    ) -> tuple[TrackedUsEquity, ...]:
        """Return active US tickers derived dynamically from v_us_tracked_universe."""
        where_sql = "WHERE universe_group = %(group)s" if group is not None else ""
        params: dict[str, Any] = {"group": group.value} if group is not None else {}
        sql = cast(
            LiteralString,
            f"""
            SELECT *
            FROM v_us_tracked_universe
            {where_sql}
            ORDER BY universe_group ASC, us_ticker ASC;
            """,
        )
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()

        return tuple(
            TrackedUsEquity(
                us_ticker=UsTicker(str(r["us_ticker"])),
                universe_group=UniverseGroup(str(r["universe_group"])),
                linked_tw_codes=tuple(TwCode(str(c)) for c in (r["linked_tw_codes"] or ())),
                linked_tw_count=int(r["linked_tw_count"]),
                adr_tw_code=TwCode(str(r["adr_tw_code"])) if r["adr_tw_code"] is not None else None,
                adr_tw_name=str(r["adr_tw_name"]) if r["adr_tw_name"] is not None else None,
                adr_exchange=str(r["adr_exchange"]) if r["adr_exchange"] is not None else None,
                adr_ratio=str(r["adr_ratio"]) if r["adr_ratio"] is not None else None,
            )
            for r in rows
        )

    def get_latest_bar_dates(self, tickers: Sequence[UsTicker]) -> dict[UsTicker, date]:
        if not tickers:
            return {}
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT us_ticker, MAX(trade_date) AS latest_date
                FROM us_daily_bars
                WHERE us_ticker = ANY(%(tickers)s)
                GROUP BY us_ticker;
                """,
                {"tickers": [str(t) for t in tickers]},
            )
            return {
                UsTicker(str(r["us_ticker"])): cast(date, r["latest_date"])
                for r in cur.fetchall()
                if r["latest_date"] is not None
            }

    def get_latest_filing_dates(self, tickers: Sequence[UsTicker]) -> dict[UsTicker, date]:
        if not tickers:
            return {}
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT us_ticker, MAX(filed_date) AS latest_date
                FROM us_sec_filings
                WHERE us_ticker = ANY(%(tickers)s)
                GROUP BY us_ticker;
                """,
                {"tickers": [str(t) for t in tickers]},
            )
            return {
                UsTicker(str(r["us_ticker"])): cast(date, r["latest_date"])
                for r in cur.fetchall()
                if r["latest_date"] is not None
            }

    def get_freshness_summary(self) -> dict[UsTicker, tuple[date | None, datetime | None]]:
        """Return `(latest_bar_date, latest_fundamentals_observed_at)` per tracked US ticker."""
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                """
                SELECT
                    u.us_ticker,
                    b.latest_bar_date,
                    f.latest_fund_at
                FROM v_us_tracked_universe u
                LEFT JOIN (
                    SELECT us_ticker, MAX(trade_date) AS latest_bar_date
                    FROM us_daily_bars
                    GROUP BY us_ticker
                ) b ON b.us_ticker = u.us_ticker
                LEFT JOIN (
                    SELECT us_ticker, MAX(observed_at) AS latest_fund_at
                    FROM us_fundamentals_snapshots
                    GROUP BY us_ticker
                ) f ON f.us_ticker = u.us_ticker;
                """
            )
            return {
                UsTicker(str(r["us_ticker"])): (
                    cast(date | None, r["latest_bar_date"]),
                    cast(datetime | None, r["latest_fund_at"]),
                )
                for r in cur.fetchall()
            }

    # --- Idempotent Writes ---

    def upsert_daily_bars(self, bars: Sequence[UsDailyBar]) -> BarUpsertResult:
        self._guard_write()
        if not bars:
            return BarUpsertResult(bars_upserted=0, bars_unchanged=0)

        written = 0
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            for bar in bars:
                cur.execute(
                    _UPSERT_US_BAR_SQL,
                    {
                        "us_ticker": str(bar.us_ticker),
                        "trade_date": bar.trade_date,
                        "open_usd": bar.open_usd,
                        "high_usd": bar.high_usd,
                        "low_usd": bar.low_usd,
                        "close_usd": bar.close_usd,
                        "volume": bar.volume,
                        "vwap_usd": bar.vwap_usd,
                        "trade_count": bar.trade_count,
                        "currency": bar.currency,
                        "feed": bar.feed,
                        "adjustment": bar.adjustment,
                        "observed_at": bar.observed_at,
                        "content_sha256": str(bar.content_sha256),
                    },
                )
                if cur.fetchone() is not None:
                    written += 1
            conn.commit()
        return BarUpsertResult(bars_upserted=written, bars_unchanged=len(bars) - written)

    def upsert_fundamentals_snapshot(self, snapshot: UsFundamentalsSnapshot) -> bool:
        self._guard_write()
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(
                _UPSERT_US_FUNDAMENTALS_SQL,
                {
                    "us_ticker": str(snapshot.us_ticker),
                    "source": snapshot.source,
                    "currency": snapshot.currency,
                    "observed_at": snapshot.observed_at,
                    "last_seen_at": snapshot.observed_at,
                    "market_cap_usd_m": snapshot.market_cap_usd_m,
                    "pe_ttm": snapshot.pe_ttm,
                    "eps_ttm_usd": snapshot.eps_ttm_usd,
                    "week52_high_usd": snapshot.week52_high_usd,
                    "week52_low_usd": snapshot.week52_low_usd,
                    "week52_high_date": snapshot.week52_high_date,
                    "week52_low_date": snapshot.week52_low_date,
                    "revenue_growth_ttm_yoy_pct": snapshot.revenue_growth_ttm_yoy_pct,
                    "gross_margin_ttm_pct": snapshot.gross_margin_ttm_pct,
                    "operating_margin_ttm_pct": snapshot.operating_margin_ttm_pct,
                    "roe_ttm_pct": snapshot.roe_ttm_pct,
                    "beta": snapshot.beta,
                    "dividend_yield_annual_pct": snapshot.dividend_yield_annual_pct,
                    "content_sha256": str(snapshot.content_sha256),
                    "raw_metrics": Jsonb(snapshot.raw_metrics),
                },
            )
            row = cur.fetchone()
            conn.commit()
        return bool(row["inserted"]) if row is not None else False

    def upsert_sec_filings(self, filings: Sequence[UsSecFiling]) -> int:
        self._guard_write()
        if not filings:
            return 0
        with self._connect() as conn, conn.cursor() as cur:
            for filing in filings:
                cur.execute(
                    _UPSERT_US_FILING_SQL,
                    {
                        "us_ticker": str(filing.us_ticker),
                        "access_number": str(filing.access_number),
                        "cik": filing.cik,
                        "form": filing.form,
                        "filed_date": filing.filed_date,
                        "accepted_at": filing.accepted_at,
                        "report_url": filing.report_url,
                        "filing_url": filing.filing_url,
                        "source": filing.source,
                        "observed_at": filing.observed_at,
                        "last_seen_at": filing.observed_at,
                    },
                )
            conn.commit()
        return len(filings)

    # --- Point-in-Time Read Queries ---

    def get_bars(
        self,
        us_ticker: UsTicker,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        as_of: datetime | None = None,
        limit: int = 260,
    ) -> list[UsDailyBar]:
        """Return chronological bars respecting effective_us_trade_date(as_of)."""
        clauses = ["us_ticker = %(us_ticker)s"]
        params: dict[str, Any] = {"us_ticker": str(us_ticker), "limit": limit}

        effective_end = end_date
        if as_of is not None:
            pit_date = effective_us_trade_date(as_of)
            effective_end = min(effective_end, pit_date) if effective_end is not None else pit_date

        if start_date is not None:
            clauses.append("trade_date >= %(start_date)s")
            params["start_date"] = start_date
        if effective_end is not None:
            clauses.append("trade_date <= %(end_date)s")
            params["end_date"] = effective_end

        sql = cast(
            LiteralString,
            f"""
            SELECT * FROM (
                SELECT *
                FROM us_daily_bars
                WHERE {' AND '.join(clauses)}
                ORDER BY trade_date DESC
                LIMIT %(limit)s
            ) recent
            ORDER BY recent.trade_date ASC;
            """,
        )
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return [_row_to_bar(r) for r in cur.fetchall()]

    def get_latest_fundamentals(
        self, us_ticker: UsTicker, *, as_of: datetime | None = None
    ) -> UsFundamentalsSnapshot | None:
        """Return latest fundamentals snapshot with observed_at <= as_of."""
        clauses = ["us_ticker = %(us_ticker)s"]
        params: dict[str, Any] = {"us_ticker": str(us_ticker)}
        if as_of is not None:
            clauses.append("observed_at <= %(as_of)s")
            params["as_of"] = as_of

        sql = cast(
            LiteralString,
            f"""
            SELECT *
            FROM us_fundamentals_snapshots
            WHERE {' AND '.join(clauses)}
            ORDER BY observed_at DESC, id DESC
            LIMIT 1;
            """,
        )
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            return _row_to_fundamentals(row) if row is not None else None

    def get_sec_filings(
        self,
        us_ticker: UsTicker,
        *,
        forms: Sequence[str] | None = None,
        as_of: datetime | None = None,
        limit: int = 10,
    ) -> list[UsSecFiling]:
        """Return SEC filings ordered by accepted_at DESC where accepted_at <= as_of."""
        clauses = ["us_ticker = %(us_ticker)s"]
        params: dict[str, Any] = {"us_ticker": str(us_ticker), "limit": limit}
        if forms:
            clauses.append("form = ANY(%(forms)s)")
            params["forms"] = [f.strip().upper() for f in forms]
        if as_of is not None:
            clauses.append("accepted_at <= %(as_of)s")
            params["as_of"] = as_of

        sql = cast(
            LiteralString,
            f"""
            SELECT *
            FROM us_sec_filings
            WHERE {' AND '.join(clauses)}
            ORDER BY accepted_at DESC, access_number DESC
            LIMIT %(limit)s;
            """,
        )
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            return [_row_to_filing(r) for r in cur.fetchall()]
