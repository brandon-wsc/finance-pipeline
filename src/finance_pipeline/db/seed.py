from __future__ import annotations

import json
from pathlib import Path

from prefect import task

from finance_pipeline.config import get_settings
from finance_pipeline.db.connection import ensure_schema, get_connection
from finance_pipeline.models import AdrMapRow

UPSERT_ADR_SQL = """
INSERT INTO kr_us_adr_map (krx_code, kr_name, us_ticker, exchange, adr_ratio, updated_at)
VALUES (%(krx_code)s, %(kr_name)s, %(us_ticker)s, %(exchange)s, %(adr_ratio)s, NOW())
ON CONFLICT (krx_code) DO UPDATE SET
    kr_name = EXCLUDED.kr_name,
    us_ticker = EXCLUDED.us_ticker,
    exchange = EXCLUDED.exchange,
    adr_ratio = EXCLUDED.adr_ratio,
    updated_at = NOW();
"""


def load_adr_seed_file(seed_path: Path) -> list[AdrMapRow]:
    raw = json.loads(seed_path.read_text(encoding="utf-8"))
    return [AdrMapRow.model_validate(item) for item in raw]


@task(name="seed-kr-us-adr-map", retries=2, retry_delay_seconds=3)
def seed_kr_us_adr_map(
    database_url: str | None = None,
    seed_path: Path | None = None,
) -> int:
    settings = get_settings()
    resolved_db_url = database_url or settings.database_url
    resolved_seed_path = seed_path or settings.resolved_adr_seed_path()

    ensure_schema(resolved_db_url)
    rows = load_adr_seed_file(resolved_seed_path)

    with get_connection(resolved_db_url) as conn:
        with conn.cursor() as cur:
            for row in rows:
                cur.execute(UPSERT_ADR_SQL, row.model_dump())
        conn.commit()
    return len(rows)


def main() -> None:
    count = seed_kr_us_adr_map.fn()
    print(f"Seeded {count} kr_us_adr_map rows.")


if __name__ == "__main__":
    main()
