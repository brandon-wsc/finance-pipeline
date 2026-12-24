from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_ADR_SEED_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "seeds" / "kr_us_adr_map.json"
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = Field(
        default="postgresql://finance:finance@localhost:5433/finance_pipeline",
        alias="DATABASE_URL",
    )

    llm_api_key: str | None = Field(default=None, alias="LLM_API_KEY")
    openai_api_key: str | None = Field(default=None, alias="OPENAI_API_KEY")
    llm_base_url: str | None = Field(default=None, alias="LLM_BASE_URL")
    openai_base_url: str | None = Field(default=None, alias="OPENAI_BASE_URL")
    openai_api_base: str | None = Field(default=None, alias="OPENAI_API_BASE")
    llm_model: str = Field(default="deepseek/deepseek-chat", alias="LLM_MODEL")

    embedding_api_key: str | None = Field(default=None, alias="EMBEDDING_API_KEY")
    embedding_base_url: str | None = Field(default=None, alias="EMBEDDING_BASE_URL")
    embedding_model: str = Field(
        default="qwen/qwen3-embedding-8b",
        alias="EMBEDDING_MODEL",
    )
    embedding_dimensions: int = Field(default=1536, alias="EMBEDDING_DIMENSIONS")

    raw_pdf_dir: Path | None = Field(default=None, alias="RAW_PDF_DIR")
    quarantine_pdf_dir: Path | None = Field(default=None, alias="QUARANTINE_PDF_DIR")
    adr_seed_path: Path = Field(
        default=DEFAULT_ADR_SEED_PATH,
        alias="ADR_SEED_PATH",
    )
    naver_request_delay_seconds: float = Field(
        default=1.0,
        alias="NAVER_REQUEST_DELAY_SECONDS",
    )
    upsert_batch_size: int = Field(default=5, ge=1, alias="UPSERT_BATCH_SIZE")
    # 0 means parse all non-disclosure pages (ADR-0001)
    pdf_max_pages: int = Field(default=0, alias="PDF_MAX_PAGES")
    chunk_max_tokens: int = Field(default=512, alias="CHUNK_MAX_TOKENS")
    chunk_overlap_tokens: int = Field(default=64, alias="CHUNK_OVERLAP_TOKENS")

    def resolved_llm_api_key(self) -> str | None:
        return self.llm_api_key or self.openai_api_key

    def resolved_llm_base_url(self) -> str | None:
        return self.llm_base_url or self.openai_base_url or self.openai_api_base

    def resolved_embedding_api_key(self) -> str | None:
        return self.embedding_api_key or self.resolved_llm_api_key()

    def resolved_embedding_base_url(self) -> str | None:
        return self.embedding_base_url or self.resolved_llm_base_url()

    def resolved_adr_seed_path(self) -> Path:
        if self.adr_seed_path.exists():
            return self.adr_seed_path
        if DEFAULT_ADR_SEED_PATH.exists():
            return DEFAULT_ADR_SEED_PATH
        return self.adr_seed_path


def get_settings() -> Settings:
    return Settings()
