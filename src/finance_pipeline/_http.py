from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import httpx


class RetryableFetchError(RuntimeError):
    """Internal signal from a single HTTP attempt that the caller may retry."""


def is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or 500 <= status_code < 600


@contextmanager
def managed_http_client(
    http_client: httpx.Client | None,
    *,
    timeout_seconds: float,
    user_agent: str,
) -> Iterator[httpx.Client]:
    if http_client is not None:
        yield http_client
        return
    with httpx.Client(
        timeout=timeout_seconds,
        follow_redirects=True,
        headers={"User-Agent": user_agent},
    ) as client:
        yield client
