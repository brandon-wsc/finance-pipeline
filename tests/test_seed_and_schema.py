from __future__ import annotations

from pathlib import Path

from finance_pipeline.db.connection import SCHEMA_PATH
from finance_pipeline.db.seed import load_adr_seed_file


def test_adr_seed_file_valid_and_unique() -> None:
    rows = load_adr_seed_file(Path("data/seeds/kr_us_adr_map.json"))
    assert len(rows) >= 8
    krx_codes = [row.krx_code for row in rows]
    us_tickers = [row.us_ticker for row in rows]
    assert len(krx_codes) == len(set(krx_codes))
    assert len(us_tickers) == len(set(us_tickers))
    assert all(len(code) == 6 and code.isdigit() for code in krx_codes)


def test_schema_sql_contains_required_tables_and_constraints() -> None:
    ddl = SCHEMA_PATH.read_text(encoding="utf-8")
    assert "CREATE EXTENSION IF NOT EXISTS vector" in ddl
    assert "CREATE TABLE IF NOT EXISTS kr_us_adr_map" in ddl
    assert "CREATE TABLE IF NOT EXISTS cross_market_signals" in ddl
    assert "CREATE TABLE IF NOT EXISTS signal_us_links" in ddl
    assert "CREATE TABLE IF NOT EXISTS signal_chunks" in ddl
    assert "CREATE TABLE IF NOT EXISTS signal_quarantine" in ddl
    assert "UNIQUE (source_market, source_doc_id)" in ddl
    assert "UNIQUE (signal_id, us_ticker)" in ddl
    assert "UNIQUE (signal_id, chunk_index)" in ddl
    assert "halfvec(1536)" in ddl
    assert "content_tsv" in ddl
    assert "ON DELETE CASCADE" in ddl
    assert "(source_market, published_at DESC)" in ddl
    assert "(source_market, source_ticker)" in ddl
    assert "'adr_1to1'" in ddl
    assert "'codename_inferred'" in ddl
    assert "'supply_chain_prior'" in ddl
    assert "'sector_readthrough'" in ddl
