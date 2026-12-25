from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

TWSE_DEFAULT_URL = "https://openapi.twse.com.tw/v1/opendata/t187ap05_L"
TPEX_DEFAULT_URL = "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O"
ALPACA_DATA_DEFAULT_URL = "https://data.alpaca.markets"
FINNHUB_DEFAULT_URL = "https://finnhub.io/api/v1"
DEFAULT_SEC_CORE_FORMS: tuple[str, ...] = ("10-K", "10-Q", "8-K", "20-F", "6-K")
DEFAULT_ENTITY_LINKS_SEED_PATH = (
    Path(__file__).resolve().parents[2] / "data" / "seeds" / "tw_us_entity_links.json"
)


def _default_entity_links_seed_path() -> Path:
    if DEFAULT_ENTITY_LINKS_SEED_PATH.is_file():
        return DEFAULT_ENTITY_LINKS_SEED_PATH
    return Path.cwd() / "data" / "seeds" / "tw_us_entity_links.json"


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
        default_factory=_default_entity_links_seed_path,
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

    # Optional US market ingestion credentials & settings (validated only by UsMarketPipeline)
    alpaca_api_key: str = Field(default="", alias="ALPACA_API_KEY")
    alpaca_api_secret: str = Field(default="", alias="ALPACA_API_SECRET")
    alpaca_data_url: str = Field(default=ALPACA_DATA_DEFAULT_URL, alias="ALPACA_DATA_URL")
    alpaca_feed: Literal["iex", "sip"] = Field(default="sip", alias="ALPACA_FEED")
    alpaca_adjustment: Literal["raw", "split", "dividend", "all"] = Field(
        default="split", alias="ALPACA_ADJUSTMENT"
    )
    finnhub_api_key: str = Field(default="", alias="FINNHUB_API_KEY")
    finnhub_base_url: str = Field(default=FINNHUB_DEFAULT_URL, alias="FINNHUB_BASE_URL")
    finnhub_min_interval_seconds: float = Field(
        default=1.05, ge=0.0, alias="FINNHUB_MIN_INTERVAL_SECONDS"
    )
    us_default_backfill_days: int = Field(
        default=365, ge=1, le=1825, alias="US_DEFAULT_BACKFILL_DAYS"
    )
    us_incremental_overlap_days: int = Field(
        default=5, ge=1, le=30, alias="US_INCREMENTAL_OVERLAP_DAYS"
    )
    us_filings_lookback_days: int = Field(
        default=365, ge=1, le=1825, alias="US_FILINGS_LOOKBACK_DAYS"
    )

    def resolved_entity_links_seed_path(self) -> Path:
        if self.entity_links_seed_path.exists():
            return self.entity_links_seed_path
        if DEFAULT_ENTITY_LINKS_SEED_PATH.exists():
            return DEFAULT_ENTITY_LINKS_SEED_PATH
        return self.entity_links_seed_path


def get_settings() -> Settings:
    return Settings()
