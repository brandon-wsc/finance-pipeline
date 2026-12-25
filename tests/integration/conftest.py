from __future__ import annotations

import os

import psycopg
import pytest

from finance_pipeline.store import SignalStore

TRUNCATE_SQL = """
TRUNCATE TABLE
    us_sec_filings,
    us_fundamentals_snapshots,
    us_daily_bars,
    signal_us_links,
    cross_market_signals,
    signal_quarantine,
    tw_monthly_revenue,
    raw_revenue_snapshots,
    tw_us_entity_links
RESTART IDENTITY CASCADE;
"""


@pytest.fixture(scope="session")
def db_url() -> str:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL not set")
    return url


@pytest.fixture
def clean_db(db_url: str) -> str:
    store = SignalStore(db_url)
    store.ensure_schema()
    with psycopg.connect(db_url, prepare_threshold=None) as conn, conn.cursor() as cur:
        cur.execute(TRUNCATE_SQL)
        conn.commit()
    return db_url
