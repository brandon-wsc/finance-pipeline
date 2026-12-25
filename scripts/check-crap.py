#!/usr/bin/env python3
"""Enforce per-function CRAP score ceiling from pytest-cov JSON and stdlib AST."""

from __future__ import annotations

import argparse
import ast
import json
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

DEFAULT_MAX_CRAP = 30.0
DEFAULT_SRC_ROOT = Path("src/finance_pipeline")


@dataclass(frozen=True)
class FunctionCrap:
    path: str
    qualname: str
    lineno: int
    complexity: int
    covered_lines: int
    total_lines: int
    coverage: float
    crap: float


def compute_crap(complexity: int, coverage: float) -> float:
    return (complexity**2) * ((1.0 - coverage) ** 3) + complexity


def _is_irrefutable_pattern(pattern: ast.pattern) -> bool:
    if isinstance(pattern, ast.MatchAs) and pattern.pattern is None:
        return True
    if isinstance(pattern, ast.MatchOr):
        return any(_is_irrefutable_pattern(sub) for sub in pattern.patterns)
    return False


def _try_complexity(stmt: ast.Try | ast.TryStar) -> int:
    total = _stmt_complexity(stmt.body) + _stmt_complexity(stmt.finalbody)
    if stmt.orelse:
        total += 1 + _stmt_complexity(stmt.orelse)
    return total + sum(1 + _stmt_complexity(h.body) for h in stmt.handlers)


def _match_complexity(stmt: ast.Match) -> int:
    total = 0
    for case in stmt.cases:
        if not (case.guard is None and _is_irrefutable_pattern(case.pattern)):
            total += 1
        total += _stmt_complexity(case.body)
    return total


def _single_stmt_complexity(stmt: ast.stmt) -> int:
    if isinstance(stmt, (ast.If, ast.For, ast.AsyncFor, ast.While)):
        return 1 + _stmt_complexity(stmt.body) + _stmt_complexity(stmt.orelse)
    if isinstance(stmt, (ast.Try, ast.TryStar)):
        return _try_complexity(stmt)
    if isinstance(stmt, (ast.With, ast.AsyncWith, ast.ClassDef)):
        return _stmt_complexity(stmt.body)
    if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return 1 + _stmt_complexity(stmt.body)
    if isinstance(stmt, ast.Match):
        return _match_complexity(stmt)
    return 0


def _stmt_complexity(stmts: Sequence[ast.stmt]) -> int:
    return sum(_single_stmt_complexity(stmt) for stmt in stmts)


def mccabe_complexity(node: ast.FunctionDef | ast.AsyncFunctionDef) -> int:
    return 1 + _stmt_complexity(node.body)


def _collect_nested_body_lines(node: ast.AST, excluded: set[int]) -> None:
    for child in ast.iter_child_nodes(node):
        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if child.body and child.end_lineno is not None:
                excluded.update(range(child.body[0].lineno, child.end_lineno + 1))
        else:
            _collect_nested_body_lines(child, excluded)


def _nested_body_lines(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> set[int]:
    excluded: set[int] = set()
    for stmt in fn.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if stmt.body and stmt.end_lineno is not None:
                excluded.update(range(stmt.body[0].lineno, stmt.end_lineno + 1))
        else:
            _collect_nested_body_lines(stmt, excluded)
    return excluded


def _child_stmt_blocks(stmt: ast.stmt) -> list[Sequence[ast.stmt]]:
    if isinstance(stmt, (ast.If, ast.For, ast.AsyncFor, ast.While)):
        return [stmt.body, stmt.orelse]
    if isinstance(stmt, (ast.Try, ast.TryStar)):
        return [stmt.body, *(h.body for h in stmt.handlers), stmt.orelse, stmt.finalbody]
    if isinstance(stmt, (ast.With, ast.AsyncWith)):
        return [stmt.body]
    if isinstance(stmt, ast.Match):
        return [case.body for case in stmt.cases]
    return []


def _iter_functions(
    stmts: Sequence[ast.stmt],
    prefix: str = "",
) -> list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]]:
    found: list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]] = []
    for stmt in stmts:
        if isinstance(stmt, ast.ClassDef):
            found.extend(_iter_functions(stmt.body, f"{prefix}{stmt.name}."))
        elif isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            qualname = f"{prefix}{stmt.name}"
            found.append((qualname, stmt))
            found.extend(_iter_functions(stmt.body, f"{qualname}."))
        else:
            for block in _child_stmt_blocks(stmt):
                found.extend(_iter_functions(block, prefix))
    return found


def analyze_file(
    source_path: Path,
    display_path: str,
    executed_lines: set[int],
    missing_lines: set[int],
) -> list[FunctionCrap]:
    source = source_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=display_path)
    results: list[FunctionCrap] = []

    for qualname, node in _iter_functions(tree.body):
        complexity = mccabe_complexity(node)
        if node.body and node.end_lineno is not None:
            body_lines = set(range(node.body[0].lineno, node.end_lineno + 1)) - _nested_body_lines(
                node
            )
            covered = len(executed_lines & body_lines)
            missing = len(missing_lines & body_lines)
        else:
            covered = 0
            missing = 0
        total = covered + missing
        coverage = (covered / total) if total > 0 else 1.0
        crap = compute_crap(complexity, coverage)
        results.append(
            FunctionCrap(
                path=display_path,
                qualname=qualname,
                lineno=node.lineno,
                complexity=complexity,
                covered_lines=covered,
                total_lines=total,
                coverage=coverage,
                crap=crap,
            )
        )
    return results


def _lookup_coverage_entry(
    file_path: Path,
    files_by_posix: dict[str, dict[str, object]],
    files_by_resolved: dict[Path, dict[str, object]],
) -> tuple[str, dict[str, object] | None]:
    posix = file_path.as_posix()
    if posix in files_by_posix:
        return posix, files_by_posix[posix]
    resolved = file_path.resolve()
    if resolved in files_by_resolved:
        return posix, files_by_resolved[resolved]
    return posix, None


def evaluate_crap(
    coverage_json: Path,
    src_root: Path,
) -> tuple[list[FunctionCrap], list[str]]:
    data = json.loads(coverage_json.read_text(encoding="utf-8"))
    raw_files: dict[str, dict[str, object]] = data.get("files", {})
    files_by_posix = {Path(k).as_posix(): v for k, v in raw_files.items()}
    files_by_resolved = {Path(k).resolve(): v for k, v in raw_files.items()}

    results: list[FunctionCrap] = []
    missing_files: list[str] = []

    for py_file in sorted(src_root.rglob("*.py")):
        display_path, entry = _lookup_coverage_entry(py_file, files_by_posix, files_by_resolved)
        if entry is None:
            missing_files.append(display_path)
            continue
        executed = {int(line) for line in entry.get("executed_lines", [])}  # type: ignore[union-attr]
        missing = {int(line) for line in entry.get("missing_lines", [])}  # type: ignore[union-attr]
        results.extend(analyze_file(py_file, display_path, executed, missing))

    return results, missing_files


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Enforce per-function CRAP score ceiling from pytest-cov JSON."
    )
    parser.add_argument(
        "coverage_json",
        type=Path,
        help="Path to coverage.json generated by pytest-cov.",
    )
    parser.add_argument(
        "--max-crap",
        type=float,
        default=DEFAULT_MAX_CRAP,
        help=f"Maximum allowed per-function CRAP score (default: {DEFAULT_MAX_CRAP}).",
    )
    parser.add_argument(
        "--src-root",
        type=Path,
        default=DEFAULT_SRC_ROOT,
        help=f"Root directory of Python sources to check (default: {DEFAULT_SRC_ROOT}).",
    )
    args = parser.parse_args(argv)

    if not args.coverage_json.exists():
        print(f"crap-gate error: coverage file not found: {args.coverage_json}", file=sys.stderr)
        return 1
    if not args.src_root.exists():
        print(f"crap-gate error: source root not found: {args.src_root}", file=sys.stderr)
        return 1

    results, missing_files = evaluate_crap(args.coverage_json, args.src_root)
    violations = sorted(
        (fn for fn in results if fn.crap > args.max_crap),
        key=lambda fn: fn.crap,
        reverse=True,
    )
    max_observed = max((fn.crap for fn in results), default=0.0)

    print(
        f"crap-gate: checked {len(results)} functions; "
        f"max CRAP = {max_observed:.2f} (limit {args.max_crap:.1f}); "
        f"violations = {len(violations)}"
    )

    for missing_path in missing_files:
        print(f"crap-gate error: missing coverage entry for {missing_path}", file=sys.stderr)

    for fn in violations[:20]:
        print(
            f"crap-gate FAIL: {fn.path}:{fn.lineno} {fn.qualname} "
            f"CRAP={fn.crap:.2f} > {args.max_crap:.1f} "
            f"(CC={fn.complexity}, cov={fn.coverage * 100:.1f}% [{fn.covered_lines}/{fn.total_lines}])",
            file=sys.stderr,
        )

    if missing_files or violations:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
