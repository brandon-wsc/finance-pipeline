from __future__ import annotations

from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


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
    llm_model: str = Field(default="gpt-4o-mini", alias="LLM_MODEL")

    raw_pdf_dir: Path = Field(default=Path("data/raw"), alias="RAW_PDF_DIR")
    quarantine_pdf_dir: Path = Field(default=Path("data/quarantine"), alias="QUARANTINE_PDF_DIR")
    adr_seed_path: Path = Field(
        default=Path("data/seeds/kr_us_adr_map.json"),
        alias="ADR_SEED_PATH",
    )
    naver_request_delay_seconds: float = Field(
        default=1.0,
        alias="NAVER_REQUEST_DELAY_SECONDS",
    )
    pdf_max_pages: int = Field(default=3, alias="PDF_MAX_PAGES")

    def resolved_llm_api_key(self) -> str | None:
        return self.llm_api_key or self.openai_api_key

    def resolved_llm_base_url(self) -> str | None:
        return self.llm_base_url or self.openai_base_url or self.openai_api_base


def get_settings() -> Settings:
    return Settings()
