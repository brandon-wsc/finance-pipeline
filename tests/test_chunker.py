from __future__ import annotations

from pathlib import Path

import pymupdf

from finance_pipeline.tasks.chunker import (
    PageMarkdown,
    TableBlock,
    bind_table_context,
    chunk_preserving_tables,
    compact_markdown_table,
    extract_pdf_pages_markdown,
    is_disclosure_page,
    parse_markdown_blocks,
    table_rows_to_markdown,
)


def _make_pdf(path: Path, page_texts: list[str]) -> Path:
    doc = pymupdf.open()
    for text in page_texts:
        page = doc.new_page()
        if text:
            page.insert_text((72, 72), text)
    doc.save(path)
    doc.close()
    return path


def test_extract_pdf_pages_reads_all_pages_and_strips_trailing_disclosure(tmp_path: Path) -> None:
    pdf_path = _make_pdf(
        tmp_path / "full_report.pdf",
        [
            "Page 1: SK Hynix HBM3E supply to NVDA accelerates.",
            "Page 2: Quarterly earnings estimate and margin expansion.",
            "Page 3: Supply chain readthrough for MU and AVGO.",
            "Page 4: Valuation multiples and FY2026 forecast table.",
            "Compliance Notice: Analyst Certification and Investment Rating history.",
        ],
    )
    pages, total_pages = extract_pdf_pages_markdown(pdf_path, max_pages=0)
    assert total_pages == 5
    assert [p.page_number for p in pages] == [1, 2, 3, 4]
    assert "Page 4" in pages[-1].markdown


def test_is_disclosure_page_never_strips_page_one() -> None:
    boilerplate = "Compliance Notice 투자등급 목표주가 추이 고지사항"
    assert not is_disclosure_page(boilerplate, page_number=1, total_pages=5)
    assert not is_disclosure_page(boilerplate, page_number=2, total_pages=6)
    assert is_disclosure_page(boilerplate, page_number=5, total_pages=6)


def test_compact_markdown_table_and_rows_conversion() -> None:
    rows: list[list[str | None]] = [
        ["Metric   ", "  2025E ", None, " 2026E "],
        ["Revenue  ", " 72,000 ", "", " 88,500 "],
        ["OP Margin", "  34.2% ", None, "  38.5% "],
    ]
    md = table_rows_to_markdown(rows)
    assert md == (
        "| Metric | 2025E | 2026E |\n"
        "| --- | --- | --- |\n"
        "| Revenue | 72,000 | 88,500 |\n"
        "| OP Margin | 34.2% | 38.5% |"
    )
    assert compact_markdown_table("| A   |   B |\n| ----- | ----- |\n| 1 | 2 |") == (
        "| A | B |\n| --- | --- |\n| 1 | 2 |"
    )


def test_bind_table_context_absorbs_korean_and_english_captions_and_footnotes() -> None:
    md = (
        "# Earnings Forecast\n\n"
        "표 1. 분기별 실적 전망\n\n"
        "단위: 십억원\n\n"
        "| Quarter | Revenue |\n"
        "| --- | --- |\n"
        "| 1Q26 | 21,500 |\n\n"
        "자료: NH투자증권 리서치센터\n\n"
        "Regular prose after footnote."
    )
    blocks = bind_table_context(parse_markdown_blocks(md))
    table_blocks = [b for b in blocks if isinstance(b, TableBlock)]
    assert len(table_blocks) == 1
    assert "표 1. 분기별 실적 전망" in table_blocks[0].markdown
    assert "단위: 십억원" in table_blocks[0].markdown
    assert "자료: NH투자증권 리서치센터" in table_blocks[0].markdown
    assert "Regular prose" not in table_blocks[0].markdown


def test_chunk_preserving_tables_defers_headings_and_keeps_oversized_tables_atomic() -> None:
    big_rows = "\n".join(f"| Row{i} | {i * 100} | {i * 200} |" for i in range(40))
    page = PageMarkdown(
        page_number=2,
        markdown=(
            "# HBM Outlook\n\n"
            "## Supply Chain\n\n"
            "Short intro paragraph about Nvidia demand.\n\n"
            "Table 1. Capacity ramp\n\n"
            f"| Item | 2025E | 2026E |\n| --- | --- | --- |\n{big_rows}\n\n"
            "Source: Broker estimates\n\n"
            "Closing commentary on margins."
        ),
        has_table=True,
    )
    chunks = chunk_preserving_tables([page], max_tokens=60, overlap_tokens=10)
    oversized = [c for c in chunks if c.oversized_table]
    assert len(oversized) == 1
    assert oversized[0].has_table is True
    assert "Row0" in oversized[0].content and "Row39" in oversized[0].content
    assert "HBM Outlook > Supply Chain" in oversized[0].heading_breadcrumb
    # Deferred heading should stay attached to intro paragraph, not create a heading-only chunk
    assert "Short intro paragraph" in chunks[0].content
    assert "## Supply Chain" in chunks[0].content
