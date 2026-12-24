from __future__ import annotations

from pathlib import Path

from finance_pipeline.config import DEFAULT_ENTITY_LINKS_SEED_PATH
from finance_pipeline.domain import AdrEntityLink, load_entity_links_seed
from finance_pipeline.store import DEFAULT_SCHEMA_PATH


def test_entity_links_seed_is_valid_and_covers_core_tw_adrs() -> None:
    links = load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH)
    assert len(links) >= 20

    adrs = {link.tw_code: link.us_ticker for link in links if isinstance(link, AdrEntityLink)}
    assert adrs == {
        "2330": "TSM",
        "2303": "UMC",
        "3711": "ASX",
        "2412": "CHT",
        "8150": "IMOS",
    }

    us_tickers = {str(link.us_ticker) for link in links}
    assert {"NVDA", "AAPL", "AMD", "AVGO", "MSFT", "META"}.issubset(us_tickers)


def test_schema_is_pure_relational_without_pgvector() -> None:
    ddl_lines = [
        line
        for line in Path(DEFAULT_SCHEMA_PATH).read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("--")
    ]
    lowered = "\n".join(ddl_lines).lower()

    assert "btree_gist" in lowered
    assert "exclude using gist" in lowered
    assert "raw_revenue_snapshots" in lowered
    assert "tw_monthly_revenue" in lowered
    assert "tw_us_entity_links" in lowered
    assert "cross_market_signals" in lowered
    assert "signal_us_links" in lowered
    assert "signal_quarantine" in lowered
    assert "v_tw_revenue_history" in lowered
    assert "v_tw_revenue_current" in lowered

    assert "pgvector" not in lowered
    assert "extension if not exists vector" not in lowered
    assert "signal_chunks" not in lowered
    assert "kr_us_adr_map" not in lowered
