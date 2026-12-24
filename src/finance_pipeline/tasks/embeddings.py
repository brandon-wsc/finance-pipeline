from __future__ import annotations

import time
from collections.abc import Callable, Sequence
from typing import TypeVar

import openai
from openai import OpenAI

from finance_pipeline.config import Settings
from finance_pipeline.errors import LLMSystemicError, LLMTransientError

DEFAULT_EMBED_BATCH_SIZE = 32
SYSTEMIC_HTTP_STATUS_CODES = frozenset({401, 402, 403})

_T = TypeVar("_T")


def format_pgvector(embedding: Sequence[float]) -> str:
    """Format a float vector as a Postgres pgvector literal string."""
    return "[" + ",".join(f"{val:.8f}" for val in embedding) + "]"


def call_openai_with_retry(
    fn: Callable[[], _T],
    *,
    operation: str,
    max_retries: int = 3,
    base_delay_seconds: float = 2.0,
) -> _T:
    """Classify OpenAI SDK errors into systemic (no retry) vs transient (bounded backoff)."""
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            return fn()
        except (openai.AuthenticationError, openai.PermissionDeniedError) as exc:
            raise LLMSystemicError(f"{operation} auth error: {exc}") from exc
        except openai.APIStatusError as exc:
            if exc.status_code in SYSTEMIC_HTTP_STATUS_CODES:
                raise LLMSystemicError(
                    f"{operation} systemic HTTP {exc.status_code}: {exc}"
                ) from exc
            if exc.status_code == 429 or exc.status_code >= 500:
                last_exc = exc
                if attempt + 1 < max_retries:
                    time.sleep(base_delay_seconds * (attempt + 1))
                continue
            raise
        except (openai.RateLimitError, openai.APITimeoutError, openai.APIConnectionError) as exc:
            last_exc = exc
            if attempt + 1 < max_retries:
                time.sleep(base_delay_seconds * (attempt + 1))
            continue

    assert last_exc is not None
    raise LLMTransientError(
        f"{operation} failed after {max_retries} attempts ({type(last_exc).__name__}): {last_exc}"
    ) from last_exc


def embed_texts(
    texts: Sequence[str],
    settings: Settings,
    batch_size: int = DEFAULT_EMBED_BATCH_SIZE,
    max_retries: int = 3,
) -> list[list[float]]:
    """Embed texts via an OpenAI-compatible /embeddings endpoint with batching and retries."""
    if not texts:
        return []

    api_key = settings.resolved_embedding_api_key()
    if not api_key:
        raise LLMSystemicError(
            "EMBEDDING_API_KEY or LLM_API_KEY is required to embed signal chunks."
        )

    client = OpenAI(
        api_key=api_key,
        base_url=settings.resolved_embedding_base_url(),
        max_retries=0,
    )
    vectors: list[list[float]] = []

    for start in range(0, len(texts), batch_size):
        batch = list(texts[start : start + batch_size])
        response = call_openai_with_retry(
            lambda b=batch: client.embeddings.create(
                model=settings.embedding_model,
                input=b,
                dimensions=settings.embedding_dimensions,
            ),
            operation="embeddings.create",
            max_retries=max_retries,
        )
        ordered = sorted(response.data, key=lambda item: item.index)
        for item in ordered:
            vec = [float(x) for x in item.embedding]
            if len(vec) != settings.embedding_dimensions:
                raise ValueError(
                    f"Expected {settings.embedding_dimensions} dims, got {len(vec)}"
                )
            vectors.append(vec)

    return vectors
