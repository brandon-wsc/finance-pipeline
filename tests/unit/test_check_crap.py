from __future__ import annotations

import ast
import importlib.util
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "check-crap.py"


def _load_check_crap() -> ModuleType:
    spec = importlib.util.spec_from_file_location("check_crap", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _ruff_bin() -> str:
    candidate = Path(sys.executable).parent / "ruff"
    if candidate.exists():
        return str(candidate)
    found = shutil.which("ruff")
    assert found is not None, "ruff binary must be available in test environment"
    return found


def _ruff_c901_map(target: Path) -> dict[tuple[str, int, str], int]:
    proc = subprocess.run(
        [
            _ruff_bin(),
            "check",
            "--select",
            "C901",
            "--config",
            "lint.mccabe.max-complexity=0",
            "--output-format=json",
            str(target),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    diagnostics = json.loads(proc.stdout)
    results: dict[tuple[str, int, str], int] = {}
    for item in diagnostics:
        rel = Path(item["filename"]).resolve().as_posix()
        match = re.match(r"`([^`]+)` is too complex \((\d+) > 0\)", item["message"])
        assert match is not None, f"unexpected ruff C901 message: {item['message']}"
        results[(rel, int(item["location"]["row"]), match.group(1))] = int(match.group(2))
    return results


@pytest.mark.parametrize(
    ("complexity", "coverage", "expected"),
    [
        (5, 0.0, 30.0),
        (6, 0.0, 42.0),
        (6, 0.5, 10.5),
        (1, 1.0, 1.0),
        (10, 1.0, 10.0),
    ],
)
def test_compute_crap_formula(complexity: int, coverage: float, expected: float) -> None:
    mod = _load_check_crap()
    assert mod.compute_crap(complexity, coverage) == pytest.approx(expected)


def test_mccabe_exact_parity_with_ruff_on_src_tree() -> None:
    mod = _load_check_crap()
    src_root = REPO_ROOT / "src" / "finance_pipeline"
    ruff_scores = _ruff_c901_map(src_root)
    assert ruff_scores, "expected Ruff C901 to report functions under src/finance_pipeline"

    ast_scores: dict[tuple[str, int, str], int] = {}
    for py_file in sorted(src_root.rglob("*.py")):
        resolved = py_file.resolve().as_posix()
        entries = mod.analyze_file(py_file, resolved, set(), set())
        for fn in entries:
            leaf_name = fn.qualname.rsplit(".", 1)[-1]
            ast_scores[(resolved, fn.lineno, leaf_name)] = fn.complexity

    assert ast_scores == ruff_scores


def test_mccabe_exact_parity_with_ruff_on_ast_constructs(tmp_path: Path) -> None:
    sample = tmp_path / "constructs.py"
    sample.write_text(
        """
def branches(x, y):
    if x == 1:
        return 1
    elif x == 2:
        return 2 if y else 3
    else:
        return 0


async def loops_and_with(ctx, items):
    with ctx:
        for item in items:
            if item:
                break
        else:
            pass
    async with ctx:
        async for item in items:
            pass
    while items:
        break
    else:
        if ctx:
            pass


def try_variants(x):
    try:
        if x:
            return 1
    except ValueError:
        return 2
    except KeyError:
        return 3
    else:
        return 4
    finally:
        if x:
            pass


def comprehensions(xs):
    a = [x for x in xs if x > 0]
    b = {x: x for x in a if x < 10}
    c = (x for x in b if x)
    return list(c)


def match_variants(x):
    match x:
        case 1:
            return 1
        case 2 if x > 0:
            return 2
        case y if y < 0:
            return 3
        case _:
            return 0


def match_irrefutable_as(x):
    match x:
        case (1 | _) as z:
            return z


def nested_defs(x):
    def inner(y):
        if y:
            return 1
        return 0

    class Local:
        def method(self, z):
            if z:
                return 1
            return 0

    return inner(x) + Local().method(x)
""".lstrip(),
        encoding="utf-8",
    )

    mod = _load_check_crap()
    ruff_scores = _ruff_c901_map(sample)
    resolved = sample.resolve().as_posix()
    ast_scores = {
        (resolved, fn.lineno, fn.qualname.rsplit(".", 1)[-1]): fn.complexity
        for fn in mod.analyze_file(sample, resolved, set(), set())
    }
    assert ast_scores == ruff_scores


def test_nested_function_lines_excluded_from_parent_coverage(tmp_path: Path) -> None:
    sample = tmp_path / "nested.py"
    sample.write_text(
        "def outer(x):\n"
        "    def inner(y):\n"
        "        a = y + 1\n"
        "        return a\n"
        "    return inner\n",
        encoding="utf-8",
    )
    mod = _load_check_crap()
    results = {
        fn.qualname: fn
        for fn in mod.analyze_file(
            sample,
            sample.as_posix(),
            executed_lines={2, 5},
            missing_lines={3, 4},
        )
    }
    assert results["outer"].covered_lines == 2
    assert results["outer"].total_lines == 2
    assert results["outer"].coverage == pytest.approx(1.0)
    assert results["outer.inner"].covered_lines == 0
    assert results["outer.inner"].total_lines == 2
    assert results["outer.inner"].coverage == pytest.approx(0.0)


def test_empty_executable_body_defaults_to_full_coverage(tmp_path: Path) -> None:
    sample = tmp_path / "empty_body.py"
    sample.write_text('def stub() -> None:\n    """Docstring only."""\n', encoding="utf-8")
    mod = _load_check_crap()
    entries = mod.analyze_file(sample, sample.as_posix(), set(), set())
    assert len(entries) == 1
    assert entries[0].total_lines == 0
    assert entries[0].coverage == pytest.approx(1.0)
    assert entries[0].crap == pytest.approx(1.0)


def _write_cc6_module(path: Path) -> None:
    path.write_text(
        "def six_paths(x):\n"
        "    if x == 1:\n"
        "        return 1\n"
        "    if x == 2:\n"
        "        return 2\n"
        "    if x == 3:\n"
        "        return 3\n"
        "    if x == 4:\n"
        "        return 4\n"
        "    if x == 5:\n"
        "        return 5\n"
        "    return 0\n",
        encoding="utf-8",
    )


def _body_lines(path: Path) -> list[int]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    fn = tree.body[0]
    assert isinstance(fn, ast.FunctionDef) and fn.end_lineno is not None
    return list(range(fn.body[0].lineno, fn.end_lineno + 1))


def test_cli_exits_zero_when_all_functions_within_limit(tmp_path: Path) -> None:
    src_dir = tmp_path / "pkg"
    src_dir.mkdir()
    mod_file = src_dir / "mod.py"
    _write_cc6_module(mod_file)
    lines = _body_lines(mod_file)
    half = len(lines) // 2

    cov_json = tmp_path / "coverage.json"
    cov_json.write_text(
        json.dumps(
            {
                "files": {
                    mod_file.as_posix(): {
                        "executed_lines": lines[:half],
                        "missing_lines": lines[half:],
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    proc = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), str(cov_json), "--src-root", str(src_dir)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "violations = 0" in proc.stdout


def test_cli_exits_one_when_function_exceeds_max_crap(tmp_path: Path) -> None:
    src_dir = tmp_path / "pkg"
    src_dir.mkdir()
    mod_file = src_dir / "mod.py"
    _write_cc6_module(mod_file)

    cov_json = tmp_path / "coverage.json"
    cov_json.write_text(
        json.dumps(
            {
                "files": {
                    mod_file.as_posix(): {
                        "executed_lines": [],
                        "missing_lines": _body_lines(mod_file),
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    proc = subprocess.run(
        [
            sys.executable,
            str(SCRIPT_PATH),
            str(cov_json),
            "--max-crap",
            "30.0",
            "--src-root",
            str(src_dir),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 1
    assert "six_paths" in proc.stderr
    assert "CRAP=42.00" in proc.stderr


def test_cli_exits_one_when_source_file_missing_from_coverage(tmp_path: Path) -> None:
    src_dir = tmp_path / "pkg"
    src_dir.mkdir()
    mod_file = src_dir / "mod.py"
    mod_file.write_text("def ok():\n    return 1\n", encoding="utf-8")

    cov_json = tmp_path / "coverage.json"
    cov_json.write_text(json.dumps({"files": {}}), encoding="utf-8")

    proc = subprocess.run(
        [sys.executable, str(SCRIPT_PATH), str(cov_json), "--src-root", str(src_dir)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 1
    assert "missing coverage entry" in proc.stderr
