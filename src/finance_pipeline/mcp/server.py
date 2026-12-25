from __future__ import annotations

from typing import Any, Literal

from finance_pipeline.mcp.service import ReadOnlyMarketService


def _load_mcp_server_class() -> Any:
    try:
        from mcp.server import MCPServer
    except ImportError as exc:
        raise RuntimeError(
            "The optional `mcp` dependency is not installed. Run `uv sync --extra mcp`."
        ) from exc
    return MCPServer


def create_mcp_server(service: ReadOnlyMarketService | None = None) -> Any:
    """Create the read-only MCPServer stdio adapter wrapping ReadOnlyMarketService."""
    mcp_server_cls = _load_mcp_server_class()
    resolved_service = service or ReadOnlyMarketService.from_settings()
    mcp = mcp_server_cls("finance-pipeline")

    @mcp.tool()
    def list_tracked_universe(
        group: Literal["all", "tw_adr", "us_supply_chain"] = "all",
    ) -> dict[str, Any]:
        """List all dynamically tracked Taiwan ADRs and US supply-chain leaders with freshness metadata."""
        return resolved_service.list_tracked_universe(group=group).model_dump(mode="json")

    @mcp.tool()
    def get_us_ticker_brief(
        us_ticker: str,
        as_of: str | None = None,
        include_bars: bool = False,
        bar_days: int = 30,
        filings_limit: int = 5,
        signals_limit: int = 6,
        exclude_lny_distorted: bool = True,
    ) -> dict[str, Any]:
        """Get a cross-market dossier for a tracked US ticker: USD price returns, Finnhub fundamentals, SEC filings, TWD ADR monthly revenue (if tw_adr), and Taiwan supply-chain signals + consensus."""
        return resolved_service.get_us_ticker_brief(
            us_ticker=us_ticker,
            as_of=as_of,
            include_bars=include_bars,
            bar_days=bar_days,
            filings_limit=filings_limit,
            signals_limit=signals_limit,
            exclude_lny_distorted=exclude_lny_distorted,
        ).model_dump(mode="json")

    @mcp.tool()
    def get_revenue_event_reactions(
        us_ticker: str,
        as_of: str | None = None,
        limit: int = 12,
        exclude_lny_distorted: bool = True,
    ) -> dict[str, Any]:
        """Compute deterministic T0/T+1/T+5/T+20 US equity price reactions and T+5 hit rate around Taiwan monthly revenue signal releases."""
        return resolved_service.get_revenue_event_reactions(
            us_ticker=us_ticker,
            as_of=as_of,
            limit=limit,
            exclude_lny_distorted=exclude_lny_distorted,
        ).model_dump(mode="json")

    @mcp.tool()
    def get_us_price_history(
        us_ticker: str,
        start_date: str | None = None,
        end_date: str | None = None,
        days: int = 60,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """Get chronological USD EOD OHLCV bars and period return/high/low summary for a tracked US ticker."""
        return resolved_service.get_us_price_history(
            us_ticker=us_ticker,
            start_date=start_date,
            end_date=end_date,
            days=days,
            as_of=as_of,
        ).model_dump(mode="json")

    @mcp.tool()
    def query_cross_market_signals(
        us_tickers: list[str] | None = None,
        tw_codes: list[str] | None = None,
        as_of: str | None = None,
        as_of_periods: list[str] | None = None,
        impact_direction: Literal["positive", "negative", "neutral", "mixed"] | None = None,
        exclude_lny_distorted: bool = True,
        min_confidence: float = 0.0,
        limit: int = 20,
    ) -> dict[str, Any]:
        """Screen look-ahead-safe Taiwan monthly revenue cross-market signals across US tickers, TW codes, periods, and impact directions."""
        return resolved_service.query_cross_market_signals(
            us_tickers=us_tickers,
            tw_codes=tw_codes,
            as_of=as_of,
            as_of_periods=as_of_periods,
            impact_direction=impact_direction,
            exclude_lny_distorted=exclude_lny_distorted,
            min_confidence=min_confidence,
            limit=limit,
        ).model_dump(mode="json")

    return mcp


def main() -> None:
    """CLI entrypoint (`finance-mcp`): run the read-only stdio MCP server."""
    create_mcp_server().run(transport="stdio")
