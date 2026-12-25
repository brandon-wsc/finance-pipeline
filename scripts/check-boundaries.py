#!/usr/bin/env python3
"""Mechanical boundary lint encoding AGENTS.md Hard Boundaries."""

from __future__ import annotations

import argparse
import ast
import re
import sys
import tomllib
from pathlib import Path

FORBIDDEN_PACKAGES: frozenset[str] = frozenset(
    {
        "pgvector",
        "pypdf",
        "pypdf2",
        "pymupdf",
        "fitz",
        "pdfplumber",
        "pdfminer",
        "openai",
        "anthropic",
        "google-genai",
        "google-generativeai",
        "langchain",
        "llama-index",
        "llamaindex",
    }
)

FORBIDDEN_IMPORTS: frozenset[str] = frozenset(
    {
        "pgvector",
        "pypdf",
        "PyPDF2",
        "fitz",
        "pdfplumber",
        "pdfminer",
        "openai",
        "anthropic",
        "langchain",
        "llama_index",
    }
)

FORBIDDEN_MCP_IMPORTS: frozenset[str] = frozenset({"httpx", "prefect", "requests", "urllib3"})

MUTATING_SQL_PATTERN = re.compile(
    r"\b(INSERT\s+INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|DROP\s+TABLE|ALTER\s+TABLE|TRUNCATE\s+TABLE|CREATE\s+TABLE)\b",
    re.IGNORECASE,
)


def _normalize_dep_name(spec: str) -> str:
    match = re.match(r"^\s*([A-Za-z0-9._-]+)", spec)
    return match.group(1).lower().replace("_", "-") if match else ""


def check_pyproject(repo: Path) -> list[str]:
    pyproject_path = repo / "pyproject.toml"
    if not pyproject_path.exists():
        return []
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    deps: list[str] = list(data.get("project", {}).get("dependencies", []))
    for group in data.get("project", {}).get("optional-dependencies", {}).values():
        deps.extend(group)
    for group in data.get("dependency-groups", {}).values():
        deps.extend(item for item in group if isinstance(item, str))

    errors: list[str] = []
    for spec in deps:
        pkg = _normalize_dep_name(spec)
        if pkg in FORBIDDEN_PACKAGES:
            errors.append(
                f"pyproject.toml: forbidden dependency '{pkg}' violates pure relational stack boundary (AGENTS.md #5)"
            )
    return errors


def _strip_sql_comments(sql: str) -> str:
    without_block = re.sub(r"/\*.*?\*/", "", sql, flags=re.DOTALL)
    return re.sub(r"--[^\n]*", "", without_block)


def check_schema(repo: Path) -> list[str]:
    schema_path = repo / "src/finance_pipeline/db/schema.sql"
    if not schema_path.exists():
        return []
    sql = _strip_sql_comments(schema_path.read_text(encoding="utf-8"))
    errors: list[str] = []

    if re.search(r"CREATE\s+EXTENSION\s+(?:IF\s+NOT\s+EXISTS\s+)?vector\b", sql, re.IGNORECASE):
        errors.append("schema.sql: pgvector extension is forbidden (AGENTS.md #5)")
    if re.search(r"\bsignal_chunks\b", sql, re.IGNORECASE):
        errors.append("schema.sql: signal_chunks table is forbidden (AGENTS.md #5)")

    table_match = re.search(
        r"CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?cross_market_signals\s*\((.*?)\);",
        sql,
        re.IGNORECASE | re.DOTALL,
    )
    if table_match and re.search(r"\bimpact_direction\b", table_match.group(1), re.IGNORECASE):
        errors.append(
            "schema.sql: impact_direction must live strictly on signal_us_links, never on cross_market_signals (AGENTS.md #2)"
        )
    return errors


def _imported_roots(tree: ast.AST) -> list[tuple[int, str]]:
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                found.append((node.lineno, alias.name.split(".")[0]))
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.append((node.lineno, node.module.split(".")[0]))
    return found


def check_python_sources(repo: Path) -> list[str]:
    src_root = repo / "src"
    if not src_root.exists():
        return []

    errors: list[str] = []
    for path in sorted(src_root.rglob("*.py")):
        rel = path.relative_to(repo).as_posix()
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=rel)
        is_mcp = rel.startswith("src/finance_pipeline/mcp/")

        for lineno, root in _imported_roots(tree):
            if root in FORBIDDEN_IMPORTS:
                errors.append(
                    f"{rel}:{lineno}: forbidden import '{root}' violates pure relational stack boundary (AGENTS.md #5)"
                )
            if is_mcp and root in FORBIDDEN_MCP_IMPORTS:
                errors.append(
                    f"{rel}:{lineno}: forbidden MCP import '{root}' violates read-only zero-live-API MCP boundary"
                )

        if is_mcp:
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    if MUTATING_SQL_PATTERN.search(node.value):
                        errors.append(
                            f"{rel}:{node.lineno}: mutating SQL literal detected in read-only MCP module"
                        )
    return errors


def check_committed_pdfs(repo: Path) -> list[str]:
    errors: list[str] = []
    for path in sorted(repo.rglob("*.pdf")):
        parts = path.relative_to(repo).parts
        if any(part in {".git", ".venv", "venv"} for part in parts):
            continue
        errors.append(
            f"{path.relative_to(repo).as_posix()}: committed PDF violates AGENTS.md #1 (never commit raw broker research)"
        )
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Enforce AGENTS.md mechanical boundaries.")
    parser.add_argument("--repo", type=Path, default=Path("."))
    args = parser.parse_args()

    errors = [
        *check_pyproject(args.repo),
        *check_schema(args.repo),
        *check_python_sources(args.repo),
        *check_committed_pdfs(args.repo),
    ]
    if errors:
        for err in errors:
            print(f"boundary-lint: {err}", file=sys.stderr)
        return 1

    print("boundary-lint: all AGENTS.md mechanical boundaries passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
