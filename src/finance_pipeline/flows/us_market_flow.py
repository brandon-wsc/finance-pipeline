from __future__ import annotations

import argparse
import dataclasses
import json
from typing import Any

from prefect import flow, get_run_logger

from finance_pipeline.us_domain import UsIngestionSummary, parse_us_tickers
from finance_pipeline.us_pipeline import UsMarketPipeline


@flow(name="us-market-flow", timeout_seconds=900)
def us_market_flow(
    backfill_days: int | None = None,
    tickers: list[str] | None = None,
) -> UsIngestionSummary:
    """Ingest Alpaca EOD bars and Finnhub fundamentals/filings for tracked US tickers."""
    logger = get_run_logger()
    pipeline = UsMarketPipeline.from_settings()
    target_tickers = parse_us_tickers(tickers) if tickers else None
    summary = pipeline.run_daily(backfill_days=backfill_days, tickers=target_tickers)
    logger.info(
        "US market flow complete: universe=%d bars_upserted=%d fundamentals_inserted=%d filings=%d",
        summary.universe_size,
        summary.bars_upserted,
        summary.fundamentals_inserted,
        summary.filings_upserted,
    )
    return summary


def _serialize_summary(summary: UsIngestionSummary) -> str:
    def _default(obj: Any) -> Any:
        if hasattr(obj, "isoformat"):
            return obj.isoformat()
        if hasattr(obj, "value"):
            return obj.value
        return str(obj)

    return json.dumps(dataclasses.asdict(summary), indent=2, default=_default)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the US market (Alpaca + Finnhub) Prefect ingestion flow."
    )
    parser.add_argument(
        "--backfill-days",
        type=int,
        default=None,
        help="Force a full historical bar backfill for the last N days across all target tickers.",
    )
    parser.add_argument(
        "--ticker",
        action="append",
        default=[],
        help="Optional US ticker subset (must exist in active tw_us_entity_links). Repeatable.",
    )
    args = parser.parse_args()
    summary = us_market_flow(
        backfill_days=args.backfill_days,
        tickers=args.ticker or None,
    )
    print(_serialize_summary(summary))


if __name__ == "__main__":
    main()
