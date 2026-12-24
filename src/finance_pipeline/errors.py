from __future__ import annotations

from finance_pipeline.models import UpsertSummary


class NaverRateLimitError(RuntimeError):
    """Raised when Naver returns persistent HTTP 403/429 after backoff retries."""

    def __init__(self, status_code: int, url: str) -> None:
        self.status_code = status_code
        self.url = url
        super().__init__(
            f"Naver rate-limited/blocked request (HTTP {status_code}) for {url}"
        )


class NaverTransientError(RuntimeError):
    """Raised when Naver returns persistent 5xx or transport/timeout errors after retries."""

    def __init__(self, url: str, detail: str) -> None:
        self.url = url
        self.detail = detail
        super().__init__(f"Transient Naver HTTP error for {url}: {detail}")


class LLMSystemicError(RuntimeError):
    """Raised on non-retryable LLM/embedding auth, billing, or missing-key failures."""


class LLMTransientError(RuntimeError):
    """Raised after bounded retries are exhausted on transient LLM/embedding API failures."""


class SystemicIngestionError(RuntimeError):
    """Raised after flushing partial upserts so Prefect Cloud marks the run Failed."""

    def __init__(self, reasons: list[str], summary: UpsertSummary) -> None:
        self.reasons = list(reasons)
        self.summary = summary
        joined = "; ".join(self.reasons)
        super().__init__(f"Systemic ingestion failure ({len(self.reasons)}): {joined}")
