from __future__ import annotations

import os

import pytest

from finance_pipeline.db.connection import ensure_schema, get_connection

TRUNCATE_SQL = """
TRUNCATE TABLE
    signal_chunks,
    signal_us_links,
    cross_market_signals,
    signal_quarantine,
    kr_us_adr_map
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
    ensure_schema(db_url)
    with get_connection(db_url) as conn, conn.cursor() as cur:
        cur.execute(TRUNCATE_SQL)
        conn.commit()
    return db_url
