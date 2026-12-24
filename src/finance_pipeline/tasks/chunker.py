from __future__ import annotations

import re
import threading
from dataclasses import dataclass
from pathlib import Path

import pdfplumber
import pymupdf

from finance_pipeline.models import RawChunk

_PYMUPDF_LOCK = threading.Lock()

_HEADING_RE = re.compile(r"^(#{1,6})\s+(.+)$")
_TABLE_SEP_RE = re.compile(r"^\|\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?$")
_TABLE_CAPTION_RE = re.compile(
    r"(?:^|\b)(?:table|exhibit|figure|chart|unit|표|그림|단위|추이|전망|실적)\b|단위\s*[:：]|<\s*표\s*\d+",
    re.IGNORECASE,
)
_TABLE_FOOTNOTE_RE = re.compile(
    r"^(?:source|note|notes|자료|주\s*\d*|출처|\*|※)\s*[:：]?",
    re.IGNORECASE,
)
_DISCLOSURE_MARKERS = (
    "compliance notice",
    "analyst certification",
    "investment rating",
    "투자등급",
    "목표주가 추이",
    "고지사항",
    "당사는 동 자료를",
    "투자 판단의 최종 책임",
    "투자의견 및 목표주가",
    "작성자의 개인적인 의견",
)


@dataclass(frozen=True)
class PageMarkdown:
    page_number: int
    markdown: str
    has_table: bool


@dataclass(frozen=True)
class HeadingBlock:
    level: int
    text: str


@dataclass(frozen=True)
class TableBlock:
    markdown: str


@dataclass(frozen=True)
class ProseBlock:
    text: str


MarkdownBlock = HeadingBlock | TableBlock | ProseBlock


def estimate_tokens(text: str) -> int:
    """Estimate token count for mixed English/Korean text without external tokenizers."""
    words = len(text.split())
    non_ws_chars = len("".join(text.split()))
    return max(words, (non_ws_chars + 2) // 3)


def compact_markdown_table(table_md: str) -> str:
    """Strip excess cell padding and redundant separator dashes (2-3x token reduction)."""
    compacted_lines: list[str] = []
    for raw_line in table_md.strip().splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if _TABLE_SEP_RE.match(line):
            cols = [c for c in line.strip("|").split("|")]
            compacted_lines.append("| " + " | ".join("---" for _ in cols) + " |")
        elif line.startswith("|"):
            cells = [re.sub(r"\s+", " ", c.strip()) for c in line.strip("|").split("|")]
            compacted_lines.append("| " + " | ".join(cells) + " |")
        else:
            compacted_lines.append(re.sub(r"\s+", " ", line))
    return "\n".join(compacted_lines)


def table_rows_to_markdown(rows: list[list[str | None]]) -> str:
    """Convert pdfplumber extracted table rows into a compacted Markdown table."""
    cleaned_rows: list[list[str]] = []
    for row in rows:
        cells = [
            re.sub(r"\s+", " ", (cell or "").replace("|", "/").strip())
            for cell in row
        ]
        if any(cells):
            cleaned_rows.append(cells)

    if len(cleaned_rows) < 2:
        return ""

    col_count = max(len(r) for r in cleaned_rows)
    if col_count < 2:
        return ""

    normalized = [r + [""] * (col_count - len(r)) for r in cleaned_rows]
    # Drop columns that are completely empty across all rows
    keep_cols = [c for c in range(col_count) if any(r[c] for r in normalized)]
    if len(keep_cols) < 2:
        return ""
    trimmed = [[r[c] for c in keep_cols] for r in normalized]

    header = "| " + " | ".join(trimmed[0]) + " |"
    sep = "| " + " | ".join("---" for _ in trimmed[0]) + " |"
    body = ["| " + " | ".join(r) + " |" for r in trimmed[1:]]
    return compact_markdown_table("\n".join([header, sep, *body]))


def is_disclosure_page(text: str, page_number: int, total_pages: int) -> bool:
    """Detect trailing Korean broker compliance/disclaimer boilerplate pages."""
    if page_number <= 1 or total_pages <= 2:
        return False
    if page_number < total_pages - 2:
        return False
    lowered = text.lower()
    hits = sum(1 for marker in _DISCLOSURE_MARKERS if marker in lowered)
    return hits >= 2


def extract_pdf_pages_markdown(
    pdf_path: Path,
    max_pages: int = 0,
) -> tuple[list[PageMarkdown], int]:
    """Extract per-page Markdown with compacted pdfplumber tables across all pages.

    `max_pages <= 0` parses the entire document (ADR-0001). Trailing Korean broker
    disclosure pages are excluded deterministically.
    """
    with _PYMUPDF_LOCK, pymupdf.open(pdf_path) as doc:
        total_pages = len(doc)
        pages_to_read = total_pages if max_pages <= 0 else min(total_pages, max_pages)
        page_texts: list[str] = []
        for idx in range(pages_to_read):
            raw_text = doc.load_page(idx).get_text("text")
            page_texts.append(raw_text.strip() if isinstance(raw_text, str) else "")

    page_tables: list[list[str]] = [[] for _ in range(pages_to_read)]
    try:
        with pdfplumber.open(pdf_path) as pdf:
            for idx in range(min(pages_to_read, len(pdf.pages))):
                extracted_tables = pdf.pages[idx].extract_tables() or []
                for raw_table in extracted_tables:
                    md = table_rows_to_markdown(raw_table)
                    if md:
                        page_tables[idx].append(md)
    except Exception:
        # Table extraction is best-effort; prose text from PyMuPDF still proceeds
        pass

    results: list[PageMarkdown] = []
    for idx in range(pages_to_read):
        page_num = idx + 1
        text = page_texts[idx]
        tables = page_tables[idx]
        if not text and not tables:
            continue
        if is_disclosure_page(text, page_num, total_pages):
            continue

        parts: list[str] = []
        if text:
            parts.append(text)
        if tables:
            parts.append("\n\n".join(tables))
        results.append(
            PageMarkdown(
                page_number=page_num,
                markdown="\n\n".join(parts),
                has_table=bool(tables),
            )
        )

    return results, total_pages


def parse_markdown_blocks(markdown: str) -> list[MarkdownBlock]:
    """Segment page Markdown into HeadingBlock, atomic TableBlock, and ProseBlock."""
    blocks: list[MarkdownBlock] = []
    lines = markdown.splitlines()
    idx = 0
    prose_buf: list[str] = []

    def flush_prose() -> None:
        if prose_buf:
            text = "\n".join(prose_buf).strip()
            if text:
                blocks.append(ProseBlock(text=text))
            prose_buf.clear()

    while idx < len(lines):
        line = lines[idx]
        stripped = line.strip()

        if not stripped:
            flush_prose()
            idx += 1
            continue

        heading_match = _HEADING_RE.match(stripped)
        if heading_match:
            flush_prose()
            blocks.append(
                HeadingBlock(
                    level=len(heading_match.group(1)),
                    text=heading_match.group(2).strip(),
                )
            )
            idx += 1
            continue

        if stripped.startswith("|") and idx + 1 < len(lines) and _TABLE_SEP_RE.match(lines[idx + 1].strip()):
            flush_prose()
            table_lines = [stripped, lines[idx + 1].strip()]
            idx += 2
            while idx < len(lines) and lines[idx].strip().startswith("|"):
                table_lines.append(lines[idx].strip())
                idx += 1
            blocks.append(TableBlock(markdown=compact_markdown_table("\n".join(table_lines))))
            continue

        prose_buf.append(stripped)
        idx += 1

    flush_prose()
    return blocks


def bind_table_context(blocks: list[MarkdownBlock]) -> list[MarkdownBlock]:
    """Bind preceding table captions/units and trailing footnotes/sources into TableBlock."""
    bound: list[MarkdownBlock] = []
    idx = 0
    while idx < len(blocks):
        block = blocks[idx]
        if not isinstance(block, TableBlock):
            bound.append(block)
            idx += 1
            continue

        prefix_parts: list[str] = []
        absorbed = 0
        while (
            absorbed < 3
            and bound
            and isinstance(bound[-1], ProseBlock)
            and estimate_tokens(bound[-1].text) <= 80
            and _TABLE_CAPTION_RE.search(bound[-1].text)
        ):
            prev = bound.pop()
            assert isinstance(prev, ProseBlock)
            prefix_parts.insert(0, prev.text)
            absorbed += 1

        suffix_parts: list[str] = []
        next_idx = idx + 1
        while next_idx < len(blocks):
            candidate = blocks[next_idx]
            if (
                isinstance(candidate, ProseBlock)
                and estimate_tokens(candidate.text) <= 220
                and _TABLE_FOOTNOTE_RE.match(candidate.text)
            ):
                suffix_parts.append(candidate.text)
                next_idx += 1
            else:
                break

        combined = "\n".join([*prefix_parts, block.markdown, *suffix_parts])
        bound.append(TableBlock(markdown=combined))
        idx = next_idx

    return bound


def _split_prose_text(text: str, max_tokens: int, overlap_tokens: int) -> list[str]:
    if estimate_tokens(text) <= max_tokens:
        return [text]

    words = text.split()
    if len(words) > 1:
        # Word-based splitting scaled to max_tokens
        step = max(1, max_tokens - overlap_tokens)
        chunks: list[str] = []
        start = 0
        while start < len(words):
            end = min(len(words), start + max_tokens)
            segment = " ".join(words[start:end])
            # Guard against long CJK tokens exceeding budget
            while estimate_tokens(segment) > max_tokens and end > start + 1:
                end -= max(1, (end - start) // 4)
                segment = " ".join(words[start:end])
            chunks.append(segment)
            if end >= len(words):
                break
            start = max(start + 1, end - min(overlap_tokens, max(0, end - start - 1)))
        return chunks

    # Fallback character-based splitting for unspaced CJK text
    char_limit = max(60, max_tokens * 3)
    char_overlap = max(0, min(overlap_tokens * 3, char_limit // 2))
    step = max(1, char_limit - char_overlap)
    return [text[i : i + char_limit] for i in range(0, len(text), step)]


class _ChunkAccumulator:
    def __init__(self, max_tokens: int, overlap_tokens: int) -> None:
        self.max_tokens = max_tokens
        self.overlap_tokens = overlap_tokens
        self.chunks: list[RawChunk] = []
        self._heading_stack: list[tuple[int, str]] = []
        self._pending_headings: list[str] = []
        self._buffer: list[str] = []
        self._buffer_page: int = 1
        self._buffer_has_table: bool = False
        self._buffer_tokens: int = 0

    def _breadcrumb(self) -> str:
        return " > ".join(text for _, text in self._heading_stack)

    def _emit_chunk(self, text: str, page_number: int, has_table: bool, oversized: bool) -> None:
        breadcrumb = self._breadcrumb()
        content = f"[{breadcrumb}]\n{text}" if breadcrumb and not text.startswith("[") else text
        self.chunks.append(
            RawChunk(
                page_number=page_number,
                chunk_index=len(self.chunks),
                has_table=has_table,
                oversized_table=oversized,
                heading_breadcrumb=breadcrumb,
                content=content.strip(),
            )
        )

    def flush(self) -> None:
        if not self._buffer:
            return
        body = "\n\n".join(self._buffer).strip()
        if body:
            self._emit_chunk(body, self._buffer_page, self._buffer_has_table, oversized=False)
        self._buffer.clear()
        self._buffer_has_table = False
        self._buffer_tokens = 0

    def _attach_pending_headings(self, piece: str) -> str:
        if not self._pending_headings:
            return piece
        prefix = "\n".join(self._pending_headings)
        self._pending_headings.clear()
        return f"{prefix}\n{piece}"

    def add_heading(self, block: HeadingBlock) -> None:
        while self._heading_stack and self._heading_stack[-1][0] >= block.level:
            self._heading_stack.pop()
        self._heading_stack.append((block.level, block.text))
        # Defer flushing on headings (hardened-doc-rag R11c) to avoid tiny fragments
        self._pending_headings.append(f"{'#' * block.level} {block.text}")

    def add_table(self, block: TableBlock, page_number: int) -> None:
        piece = self._attach_pending_headings(block.markdown)
        tokens = estimate_tokens(piece)
        if tokens > self.max_tokens:
            self.flush()
            self._emit_chunk(piece, page_number, has_table=True, oversized=True)
            return
        if self._buffer and self._buffer_tokens + tokens > self.max_tokens:
            self.flush()
        if not self._buffer:
            self._buffer_page = page_number
        self._buffer.append(piece)
        self._buffer_has_table = True
        self._buffer_tokens += tokens

    def add_prose(self, block: ProseBlock, page_number: int) -> None:
        segments = _split_prose_text(block.text, self.max_tokens, self.overlap_tokens)
        for seg in segments:
            piece = self._attach_pending_headings(seg)
            tokens = estimate_tokens(piece)
            if self._buffer and self._buffer_tokens + tokens > self.max_tokens:
                self.flush()
            if not self._buffer:
                self._buffer_page = page_number
            self._buffer.append(piece)
            self._buffer_tokens += tokens


def chunk_preserving_tables(
    pages: list[PageMarkdown],
    max_tokens: int = 512,
    overlap_tokens: int = 64,
) -> list[RawChunk]:
    """Chunk per-page Markdown while preserving atomic tables and deferred headings."""
    acc = _ChunkAccumulator(max_tokens=max_tokens, overlap_tokens=overlap_tokens)
    for page in pages:
        blocks = bind_table_context(parse_markdown_blocks(page.markdown))
        for block in blocks:
            if isinstance(block, HeadingBlock):
                acc.add_heading(block)
            elif isinstance(block, TableBlock):
                acc.add_table(block, page.page_number)
            else:
                acc.add_prose(block, page.page_number)
    acc.flush()
    return acc.chunks
