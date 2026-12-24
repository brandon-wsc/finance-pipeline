from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, field_validator

ReportType = Literal["company", "industry"]
MappingType = Literal[
    "adr_1to1",
    "explicit",
    "codename_inferred",
    "supply_chain_prior",
    "sector_readthrough",
]
LLMMappingType = Literal[
    "explicit",
    "codename_inferred",
    "supply_chain_prior",
    "sector_readthrough",
]
ImpactDirection = Literal["positive", "negative", "neutral", "mixed"]


class AdrMapRow(BaseModel):
    krx_code: str
    kr_name: str
    us_ticker: str
    exchange: str
    adr_ratio: str

    @field_validator("us_ticker")
    @classmethod
    def _normalize_us_ticker(cls, value: str) -> str:
        return value.strip().upper()

    @field_validator("krx_code")
    @classmethod
    def _normalize_krx_code(cls, value: str) -> str:
        return value.strip()


class ReportListing(BaseModel):
    report_type: ReportType
    nid: str
    doc_id: str
    krx_code: str | None = None
    subject_name: str
    title: str
    broker: str
    published_date: str  # YYYY-MM-DD
    published_at: datetime
    detail_url: str
    pdf_url: str | None = None

    @property
    def published_month(self) -> str:
        return self.published_date[:7]


class DownloadedReport(BaseModel):
    listing: ReportListing
    pdf_path: Path
    size_bytes: int


class USLinkCandidate(BaseModel):
    us_ticker: str
    mapping_type: MappingType = "supply_chain_prior"
    confidence: float = Field(default=0.7, ge=0.0, le=1.0)
    impact_direction: ImpactDirection = "neutral"
    relationship: str = ""
    evidence_quote: str = ""

    @field_validator("us_ticker")
    @classmethod
    def _normalize_ticker(cls, value: str) -> str:
        return value.strip().upper()


class ExtractedReportPayload(BaseModel):
    broker: str
    rating: str | None = None
    target_price_krw: int | None = None
    as_of_period: str | None = None
    key_catalysts: list[str] = Field(default_factory=list)
    risks: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)
    english_summary: str
    us_links: list[USLinkCandidate] = Field(default_factory=list)


class RawChunk(BaseModel):
    page_number: int = Field(ge=1)
    chunk_index: int = Field(ge=0)
    has_table: bool = False
    oversized_table: bool = False
    heading_breadcrumb: str = ""
    content: str


class SignalChunk(BaseModel):
    page_number: int = Field(ge=1)
    chunk_index: int = Field(ge=0)
    has_table: bool = False
    content: str
    embedding: list[float]


class ExtractedSignal(BaseModel):
    listing: ReportListing
    extracted: ExtractedReportPayload
    total_pages: int = 0
    page_count_extracted: int = 0
    chunks: list[SignalChunk] = Field(default_factory=list)


class UpsertSummary(BaseModel):
    signals_upserted: int = 0
    links_upserted: int = 0
    chunks_upserted: int = 0
    skipped_existing_count: int = 0
    skipped_download_count: int = 0
    quarantined_count: int = 0
    signal_ids: list[int] = Field(default_factory=list)


class RetrievedChunk(BaseModel):
    chunk_id: int
    signal_id: int
    source_doc_id: str
    source_name: str | None
    title: str
    broker: str | None
    source_url: str
    published_at: datetime
    as_of_period: str | None
    page_number: int
    chunk_index: int
    has_table: bool
    content: str
    us_tickers: list[str] = Field(default_factory=list)
    dense_similarity: float
    lexical_score: float
    rrf_score: float
