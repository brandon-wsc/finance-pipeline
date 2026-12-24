from __future__ import annotations

import time
from collections.abc import Sequence

from openai import OpenAI

from finance_pipeline.config import Settings

DEFAULT_EMBED_BATCH_SIZE = 32


def format_pgvector(embedding: Sequence[float]) -> str:
    """Format a float vector as a Postgres pgvector literal string."""
    return "[" + ",".join(f"{val:.8f}" for val in embedding) + "]"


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
        raise RuntimeError(
            "EMBEDDING_API_KEY or LLM_API_KEY is required to embed signal chunks."
        )

    client = OpenAI(
        api_key=api_key,
        base_url=settings.resolved_embedding_base_url(),
    )
    vectors: list[list[float]] = []

    for start in range(0, len(texts), batch_size):
        batch = list(texts[start : start + batch_size])
        last_exc: Exception | None = None
        for attempt in range(max_retries):
            try:
                response = client.embeddings.create(
                    model=settings.embedding_model,
                    input=batch,
                    dimensions=settings.embedding_dimensions,
                )
                ordered = sorted(response.data, key=lambda item: item.index)
                for item in ordered:
                    vec = [float(x) for x in item.embedding]
                    if len(vec) != settings.embedding_dimensions:
                        raise ValueError(
                            f"Expected {settings.embedding_dimensions} dims, got {len(vec)}"
                        )
                    vectors.append(vec)
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                if attempt + 1 < max_retries:
                    time.sleep(2.0 * (attempt + 1))
        if last_exc is not None:
            raise last_exc

    return vectors
