from __future__ import annotations

import argparse
import dataclasses
import json
from typing import Any

from prefect import flow, get_run_logger

from finance_pipeline.domain import IngestionSummary
from finance_pipeline.pipeline import RevenuePipeline


@flow(name="tw-revenue-flow", timeout_seconds=600)
def tw_revenue_flow(force_reprocess: bool = False) -> IngestionSummary:
    """Ingest TWSE and TPEx OpenAPI monthly revenue snapshots into PostgreSQL."""
    logger = get_run_logger()
    pipeline = RevenuePipeline.from_settings()
    summary = pipeline.run_daily(force_reprocess=force_reprocess)
    logger.info("TW revenue flow complete: %d markets processed.", len(summary.results))
    return summary


def _serialize_summary(summary: IngestionSummary) -> str:
    def _default(obj: Any) -> Any:
        if hasattr(obj, "isoformat"):
            return obj.isoformat()
        if hasattr(obj, "value"):
            return obj.value
        return str(obj)

    return json.dumps(dataclasses.asdict(summary), indent=2, default=_default)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the TWSE/TPEx monthly revenue Prefect flow.")
    parser.add_argument(
        "--force-reprocess",
        action="store_true",
        help="Re-run signal generation and clear resolved quarantine rows even if snapshot hash matches.",
    )
    args = parser.parse_args()
    summary = tw_revenue_flow(force_reprocess=args.force_reprocess)
    print(_serialize_summary(summary))


if __name__ == "__main__":
    main()
