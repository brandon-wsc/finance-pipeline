from __future__ import annotations

from decimal import Decimal
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

TWSE_DEFAULT_URL = "https://openapi.twse.com.tw/v1/opendata/t187ap05_L"
TPEX_DEFAULT_URL = "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O"
DEFAULT_ENTITY_LINKS_SEED_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "seeds" / "tw_us_entity_links.json"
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
    twse_url: str = Field(default=TWSE_DEFAULT_URL, alias="TWSE_OPENAPI_URL")
    tpex_url: str = Field(default=TPEX_DEFAULT_URL, alias="TPEX_OPENAPI_URL")
    entity_links_seed_path: Path = Field(
        default=DEFAULT_ENTITY_LINKS_SEED_PATH,
        alias="ENTITY_LINKS_SEED_PATH",
    )
    http_timeout_seconds: float = Field(default=20.0, gt=0.0, alias="HTTP_TIMEOUT_SECONDS")
    http_max_retries: int = Field(default=3, ge=1, alias="HTTP_MAX_RETRIES")
    http_backoff_seconds: float = Field(default=1.0, ge=0.0, alias="HTTP_BACKOFF_SECONDS")
    yoy_neutral_deadband_pct: Decimal = Field(
        default=Decimal("2.0"),
        ge=Decimal("0.0"),
        alias="YOY_NEUTRAL_DEADBAND_PCT",
    )

    def resolved_entity_links_seed_path(self) -> Path:
        if self.entity_links_seed_path.exists():
            return self.entity_links_seed_path
        if DEFAULT_ENTITY_LINKS_SEED_PATH.exists():
            return DEFAULT_ENTITY_LINKS_SEED_PATH
        return self.entity_links_seed_path


def get_settings() -> Settings:
    return Settings()
