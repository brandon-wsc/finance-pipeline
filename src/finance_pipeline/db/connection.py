from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, LiteralString, cast

import psycopg
from psycopg import Connection

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


@contextmanager
def get_connection(database_url: str) -> Iterator[Connection[Any]]:
    # prepare_threshold=None keeps psycopg v3 safe with Neon/Supabase PgBouncer transaction pooling
    with psycopg.connect(database_url, prepare_threshold=None) as conn:
        yield conn


def ensure_schema(database_url: str) -> None:
    ddl = cast(LiteralString, SCHEMA_PATH.read_text(encoding="utf-8"))
    with (
        psycopg.connect(database_url, autocommit=True, prepare_threshold=None) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(ddl)
