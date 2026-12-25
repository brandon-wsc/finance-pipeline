#!/usr/bin/env python3
"""Fail PRs that change contract/schema/seed/MCP files without updating docs/adr/ or CONTEXT.md."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

CONTRACT_PATHS: tuple[str, ...] = (
    "src/finance_pipeline/db/schema.sql",
    "data/seeds/tw_us_entity_links.json",
    "src/finance_pipeline/mcp/schemas.py",
    "src/finance_pipeline/mcp/server.py",
)

DOC_PREFIXES: tuple[str, ...] = ("docs/adr/",)
DOC_FILES: tuple[str, ...] = ("CONTEXT.md",)


def changed_files(repo: Path, base: str, head: str) -> list[str]:
    result = subprocess.run(
        ["git", "-C", str(repo), "diff", "--name-only", f"{base}...{head}"],
        capture_output=True,
        text=True,
        check=True,
    )
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def evaluate(files: list[str], labels: set[str]) -> tuple[bool, str]:
    touched_contracts = [path for path in files if path in CONTRACT_PATHS]
    if not touched_contracts:
        return True, "contract-drift: no contract paths changed."

    if "contract-exempt" in labels:
        return True, f"contract-drift: exempt via label for {touched_contracts}."

    touched_docs = [
        path
        for path in files
        if path in DOC_FILES or any(path.startswith(prefix) for prefix in DOC_PREFIXES)
    ]
    if touched_docs:
        return (
            True,
            f"contract-drift: contract change {touched_contracts} accompanied by {touched_docs}.",
        )

    return (
        False,
        "contract-drift: contract files changed without updating docs/adr/ or CONTEXT.md "
        f"(or adding the 'contract-exempt' label): {', '.join(touched_contracts)}",
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Check contract-drift gate on a git diff.")
    parser.add_argument("--repo", type=Path, default=Path("."))
    parser.add_argument("--base", required=True)
    parser.add_argument("--head", required=True)
    parser.add_argument(
        "--labels",
        default="",
        help="Comma-separated PR labels (e.g. 'contract-exempt').",
    )
    args = parser.parse_args()

    labels = {label.strip() for label in args.labels.split(",") if label.strip()}
    files = changed_files(args.repo, args.base, args.head)
    ok, message = evaluate(files, labels)
    print(message, file=sys.stdout if ok else sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
