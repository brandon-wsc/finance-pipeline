#!/usr/bin/env python3
"""Advisory audit gate flagging bare except clauses and silent exception swallowing."""

from __future__ import annotations

import argparse
import ast
import sys
from pathlib import Path


def _is_silent_body(body: list[ast.stmt]) -> bool:
    if len(body) != 1:
        return False
    stmt = body[0]
    if isinstance(stmt, (ast.Pass, ast.Continue)):
        return True
    if isinstance(stmt, ast.Return) and (
        stmt.value is None
        or (isinstance(stmt.value, ast.Constant) and stmt.value.value is None)
    ):
        return True
    return False


def scan_repo(repo: Path) -> list[str]:
    src_root = repo / "src"
    if not src_root.exists():
        return []

    findings: list[str] = []
    for path in sorted(src_root.rglob("*.py")):
        rel = path.relative_to(repo).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=rel)
        for node in ast.walk(tree):
            if not isinstance(node, ast.ExceptHandler):
                continue
            if node.type is None:
                findings.append(f"{rel}:{node.lineno}: bare 'except:' clause")
                continue
            exc_name = ast.unparse(node.type)
            if _is_silent_body(node.body) and exc_name in {"Exception", "BaseException"}:
                findings.append(
                    f"{rel}:{node.lineno}: broad 'except {exc_name}' silently swallows error"
                )
            elif len(node.body) == 1 and isinstance(node.body[0], ast.Pass):
                findings.append(
                    f"{rel}:{node.lineno}: 'except {exc_name}: pass' silently ignores error"
                )
    return findings


def main() -> int:
    parser = argparse.ArgumentParser(description="Advisory scan for swallowed exceptions.")
    parser.add_argument("--repo", type=Path, default=Path("."))
    args = parser.parse_args()

    findings = scan_repo(args.repo)
    if findings:
        for item in findings:
            print(f"audit-gate warning: {item}", file=sys.stderr)
        return 1

    print("audit-gate: no bare or silently swallowed exceptions detected.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
