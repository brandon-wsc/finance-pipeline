from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

import pytest
import yaml
from prefect.utilities.templating import apply_values

from finance_pipeline import config as config_module

REPO_ROOT = Path(__file__).resolve().parents[1]
PREFECT_YAML_PATH = REPO_ROOT / "prefect.yaml"
CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yml"
DEPLOY_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "deploy.yml"


def _load_yaml(path: Path) -> dict[Any, Any]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(raw, dict)
    return raw


def _workflow_triggers(workflow: dict[Any, Any]) -> dict[str, Any]:
    # PyYAML 1.1 parses bare `on:` as boolean True.
    triggers = workflow.get("on", workflow.get(True))
    assert isinstance(triggers, dict)
    return triggers


def test_prefect_yaml_resolves_deploy_branch_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PREFECT_DEPLOY_BRANCH", "release/v0.2")
    config = _load_yaml(PREFECT_YAML_PATH)

    resolved_pull = apply_values(config["pull"], {}, remove_notset=False)
    assert isinstance(resolved_pull, list)
    assert resolved_pull[0]["prefect.deployments.steps.git_clone"]["branch"] == "release/v0.2"


def test_prefect_yaml_deployments_resolve_to_real_flow_entrypoints() -> None:
    config = _load_yaml(PREFECT_YAML_PATH)
    deployments = {item["name"]: item for item in config["deployments"]}

    assert {"tw-revenue-daily", "us-market-daily"}.issubset(deployments)

    for name in ("tw-revenue-daily", "us-market-daily"):
        file_rel, attr = deployments[name]["entrypoint"].split(":", maxsplit=1)
        entrypoint_file = REPO_ROOT / file_rel
        assert entrypoint_file.is_file(), f"missing entrypoint file for {name}: {file_rel}"

        module_name = file_rel.removeprefix("src/").removesuffix(".py").replace("/", ".")
        module = importlib.import_module(module_name)
        assert callable(getattr(module, attr))


def test_release_workflows_wire_ci_via_workflow_call_without_duplicate_triggers() -> None:
    ci = _load_yaml(CI_WORKFLOW_PATH)
    deploy = _load_yaml(DEPLOY_WORKFLOW_PATH)

    ci_triggers = _workflow_triggers(ci)
    assert "workflow_call" in ci_triggers
    assert ci_triggers["push"]["branches"] == ["main"]

    deploy_triggers = _workflow_triggers(deploy)
    assert deploy_triggers["push"]["branches"] == ["release/**"]
    assert "workflow_dispatch" in deploy_triggers

    jobs = deploy["jobs"]
    assert jobs["ci"]["uses"] == "./.github/workflows/ci.yml"
    assert jobs["ci"]["secrets"] == "inherit"
    assert jobs["ci"]["if"] == "startsWith(github.ref, 'refs/heads/release/')"
    assert jobs["deploy"]["needs"] == "ci"
    assert jobs["deploy"]["if"] == "startsWith(github.ref, 'refs/heads/release/')"
    assert jobs["deploy"]["environment"] == "production"


def test_prefect_yaml_managed_pool_installs_release_branch_from_git(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PREFECT_DEPLOY_BRANCH", "release/v0.2")
    config = _load_yaml(PREFECT_YAML_PATH)

    expected_pkg = "git+https://github.com/brandon-wsc/finance-pipeline.git@release/v0.2"
    for deployment in config["deployments"]:
        resolved = apply_values(deployment, {}, remove_notset=False)
        assert isinstance(resolved, dict)
        work_pool = resolved["work_pool"]
        assert work_pool["name"] == "finance-pipeline"
        assert work_pool["job_variables"]["pip_packages"] == [expected_pkg]


def test_entity_links_seed_path_falls_back_to_cwd_for_wheel_installs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    missing = tmp_path / "site-packages" / "data" / "seeds" / "tw_us_entity_links.json"
    monkeypatch.setattr(config_module, "DEFAULT_ENTITY_LINKS_SEED_PATH", missing)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ENTITY_LINKS_SEED_PATH", raising=False)

    settings = config_module.Settings(_env_file=None)  # type: ignore[call-arg]
    assert settings.entity_links_seed_path == tmp_path / "data" / "seeds" / "tw_us_entity_links.json"
