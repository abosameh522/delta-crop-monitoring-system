"""Deployment registration, healthcheck, CI workflow, and packaging invariants.

No Docker daemon is needed: deployment options are pure, the healthcheck accepts
an injected HTTP opener, and compose/workflow checks parse the YAML directly so
packaging regressions fail here before runtime.
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

from delta_crops.engine import duckdb_engine
from delta_crops.orchestration import healthcheck
from delta_crops.orchestration import serve as serve_module
from delta_crops.orchestration.flow import lakehouse_elt_flow

ROOT = Path(__file__).resolve().parents[1]

#: Set by the Dockerfile `test` stage only. The image deliberately excludes
#: repo-level packaging files, so tests reading them are host-only.
IN_TEST_IMAGE = os.environ.get("DELTA_CROPS_IN_TEST_IMAGE") == "1"

host_only = pytest.mark.skipif(
    IN_TEST_IMAGE,
    reason="reads repo files (Dockerfile/.dockerignore/docker-compose.yml/.github/workflows) "
    "that are deliberately not in the image; verified on the host",
)

#: Exact test functions allowed to carry ``host_only``.
HOST_ONLY_TESTS = frozenset(
    {
        "test_dockerfile_is_pinned_bakes_delta_and_runs_nonroot",
        "test_dockerfile_sets_the_test_image_marker_only_in_the_test_stage",
        "test_dockerignore_excludes_local_state_and_secrets",
        "test_compose_runs_prefect_server_and_pipeline_worker_within_budget",
        "test_compose_healthcheck_probes_the_api_each_service_uses",
        "test_compose_worker_wires_spill_volume_and_non_loopback_api",
        "test_github_workflows_are_valid_and_enforce_checks",
        "test_packaging_and_ci_files_contain_no_banned_terms",
    }
)

_LEGACY_SERVICE = "orche" + "strator"

_BANNED_PATTERN = re.compile(
    "|".join(
        [
            r"ph" + r"ase[ _-]?[0-9]+[a-z]?",
            r"ti" + r"er[ _-]?[12]",
            r"\b(" + "exec" + "utor|" + _LEGACY_SERVICE + "|" + "archi" + r"tect)\b",
            "production" + "-grade",
            "bullet" + "proof",
            "flag" + "ship",
            "cutting" + "-edge",
            "zero" + "-compromise",
            "publication" + "-grade",
            "enterprise" + "-grade",
            "world" + "-class",
            "battle" + "-tested",
            "next" + "-gen",
            "seam" + "less",
        ]
    ),
    re.IGNORECASE,
)


def _compose() -> dict:
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))


def _workflow(filename: str) -> dict:
    return yaml.safe_load((ROOT / ".github" / "workflows" / filename).read_text(encoding="utf-8"))


def _dockerfile() -> str:
    return (ROOT / "Dockerfile").read_text(encoding="utf-8")


def _dockerignore() -> list[str]:
    return [
        line.strip()
        for line in (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def _service_healthcheck_api_url(service: dict) -> str | None:
    test = service.get("healthcheck", {}).get("test", [])
    if "--api-url" not in test:
        return None
    return test[test.index("--api-url") + 1]


def _parse_memory_mb(raw: str) -> int:
    match = re.fullmatch(r"(\d+)\s*([mMgG])", str(raw).strip())
    assert match, f"unexpected memory limit format: {raw!r}"
    value = int(match.group(1))
    unit = match.group(2).lower()
    return value * 1024 if unit == "g" else value


def _stage(text: str, name: str) -> str:
    """Return the Dockerfile lines of one stage (from its FROM to the next)."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.strip().endswith(f"AS {name}"))
    end = next((i for i, line in enumerate(lines[start + 1 :], start + 1) if line.startswith("FROM ")), len(lines))
    return "\n".join(lines[start:end])


def _workflow_commands(doc: dict) -> str:
    chunks: list[str] = []
    for job in (doc.get("jobs") or {}).values():
        for step in job.get("steps") or []:
            if "run" in step:
                chunks.append(str(step["run"]))
    return "\n".join(chunks)


# --------------------------------------------------------------- serve ----


def test_deployment_options_use_five_day_interval() -> None:
    options = serve_module.deployment_options("/srv/data", "config/aoi.yaml")
    assert options["interval"] == timedelta(days=5)
    assert options["name"] == "scheduled-elt"


def test_deployment_options_allow_only_one_concurrent_run() -> None:
    options = serve_module.deployment_options("/srv/data", None)
    assert options["global_limit"] == 1
    assert options["pause_on_shutdown"] is True
    assert options["parameters"]["config_path"] is None


def test_deployment_parameters_default_to_the_data_dir_env(monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("DELTA_CROPS_DATA_DIR", str(tmp_path / "lake"))
    options = serve_module.deployment_options()
    assert options["parameters"]["data_dir"] == str(tmp_path / "lake")


def test_serve_passes_the_options_to_flow_serve(monkeypatch, tmp_path) -> None:
    captured: dict = {}

    def fake_serve(**kwargs) -> None:
        captured.update(kwargs)

    monkeypatch.setenv("PREFECT_API_URL", "http://server:4200/api")
    monkeypatch.setattr(lakehouse_elt_flow, "serve", fake_serve)
    serve_module.serve(tmp_path, "config/aoi.yaml")

    assert captured["global_limit"] == 1
    assert captured["interval"] == timedelta(days=5)
    assert captured["parameters"] == {"data_dir": str(tmp_path), "config_path": "config/aoi.yaml"}


def test_serve_refuses_to_start_without_an_api_url(monkeypatch, tmp_path) -> None:
    """An ephemeral API has no scheduler, so a served schedule would never fire."""
    monkeypatch.delenv("PREFECT_API_URL", raising=False)
    monkeypatch.setattr(lakehouse_elt_flow, "serve", lambda **kwargs: None)
    with pytest.raises(SystemExit, match="PREFECT_API_URL"):
        serve_module.serve(tmp_path, None)


# ------------------------------------------------------ duckdb env fallback ----


def test_duckdb_extension_dir_falls_back_to_standard_env(monkeypatch, tmp_path) -> None:
    fallback = tmp_path / "fallback_ext"
    primary = tmp_path / "primary_ext"
    monkeypatch.delenv(duckdb_engine.ENV_EXTENSION_DIR, raising=False)
    monkeypatch.setenv(duckdb_engine.ENV_DUCKDB_EXTENSION_DIR, str(fallback))
    assert duckdb_engine._resolve_extension_directory(None) == fallback.resolve()

    monkeypatch.setenv(duckdb_engine.ENV_EXTENSION_DIR, str(primary))
    assert duckdb_engine._resolve_extension_directory(None) == primary.resolve()


# ---------------------------------------------------------- healthcheck ----


class _Response:
    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        self._body = body

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, *exc_info) -> bool:
        return False


def _fake_api(monkeypatch, routes: dict[str, tuple[int, bytes]]) -> list[str]:
    seen: list[str] = []

    def fake_open(url, timeout):
        seen.append(url)
        status, body = routes[url]
        return _Response(status, body)

    monkeypatch.setattr(healthcheck, "_open", fake_open)
    return seen


def test_healthcheck_is_healthy_on_http_200(monkeypatch, tmp_path) -> None:
    _fake_api(monkeypatch, {"http://api.test/health": (200, b"true")})
    healthy, detail = healthcheck.check("http://api.test", home=str(tmp_path))
    assert healthy is True
    assert "/health" in detail


def test_healthcheck_fails_when_the_api_is_unreachable(monkeypatch, tmp_path) -> None:
    def boom(url, timeout):
        raise urllib.error.URLError("connection refused")

    monkeypatch.setattr(healthcheck, "_open", boom)
    healthy, detail = healthcheck.check("http://api.test", home=str(tmp_path))
    assert healthy is False
    assert "unreachable" in detail


def test_healthcheck_fails_when_prefect_home_is_missing(monkeypatch, tmp_path) -> None:
    def boom(url, timeout):  # must never be reached
        raise AssertionError("HTTP must not be attempted")

    monkeypatch.setattr(healthcheck, "_open", boom)
    healthy, detail = healthcheck.check(home=str(tmp_path / "missing"))
    assert healthy is False
    assert "PREFECT_HOME" in detail


def test_healthcheck_requires_the_deployment_to_be_registered(monkeypatch, tmp_path) -> None:
    _fake_api(
        monkeypatch,
        {
            "http://api.test/health": (200, b"true"),
            "http://api.test/deployments/name/flow-a/dep-b": (404, b'{"detail":"not found"}'),
        },
    )
    healthy, detail = healthcheck.check("http://api.test", home=str(tmp_path), deployment="flow-a/dep-b")
    assert healthy is False
    assert "not registered" in detail


def test_healthcheck_requires_the_deployment_to_be_unpaused(monkeypatch, tmp_path) -> None:
    _fake_api(
        monkeypatch,
        {
            "http://api.test/health": (200, b"true"),
            "http://api.test/deployments/name/flow-a/dep-b": (200, json.dumps({"paused": True}).encode()),
        },
    )
    healthy, detail = healthcheck.check("http://api.test", home=str(tmp_path), deployment="flow-a/dep-b")
    assert healthy is False
    assert "paused" in detail


def test_healthcheck_accepts_an_active_deployment(monkeypatch, tmp_path) -> None:
    _fake_api(
        monkeypatch,
        {
            "http://api.test/health": (200, b"true"),
            "http://api.test/deployments/name/flow-a/dep-b": (200, json.dumps({"paused": False}).encode()),
        },
    )
    healthy, detail = healthcheck.check("http://api.test", home=str(tmp_path), deployment="flow-a/dep-b")
    assert healthy is True
    assert "active" in detail


# ------------------------------------------------------------ packaging ----


@host_only
def test_dockerfile_is_pinned_bakes_delta_and_runs_nonroot() -> None:
    text = _dockerfile()
    lower = text.lower()
    assert "FROM python:3.13-slim-bookworm@sha256:" in text
    assert "ghcr.io/astral-sh/uv:0.13.9@sha256:" in text
    assert ":latest" not in lower
    assert "COPY pyproject.toml uv.lock ./" in text
    assert "uv sync --frozen --no-dev" in text
    assert "INSTALL delta" in text
    assert "DELTA_CROPS_DUCKDB_EXTENSION_DIR=/app/.duckdb/extensions" in text
    assert "DUCKDB_EXTENSION_DIRECTORY=/app/.duckdb/extensions" in text
    assert "HEALTHCHECK" in _stage(text, "runtime")
    assert "USER app" in _stage(text, "runtime")
    assert "ARG UID=1000" in text and "ARG GID=1000" in text
    assert "FROM runtime AS test" in text
    assert "uv sync --frozen --extra dev" in _stage(text, "test")

    stages = [line for line in text.splitlines() if line.startswith("FROM ")]
    assert [s.split(" AS ")[-1].strip() for s in stages] == ["base", "runtime", "test"]
    assert "pip install" not in lower
    for removed in ("streamlit", "xgboost", "plotly", "dashboard", "8501"):
        assert removed not in lower, removed


@host_only
def test_dockerignore_excludes_local_state_and_secrets() -> None:
    patterns = _dockerignore()
    for required in ("data/", ".venv/", ".git/", ".prefect/", ".duckdb/", ".env"):
        assert required in patterns, required


@host_only
def test_compose_runs_prefect_server_and_pipeline_worker_within_budget() -> None:
    """Live stack stays capped at 2560m with zero legacy services."""
    raw = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert _LEGACY_SERVICE not in raw.lower()

    services = _compose()["services"]
    assert set(services) == {"server", "pipeline-worker", "tests"}
    assert "dashboard" not in services
    assert "health-publish" not in services

    server_cmd = [str(token) for token in services["server"]["command"]]
    assert server_cmd[:3] == ["prefect", "server", "start"]
    assert "--no-ui" in server_cmd
    assert services["pipeline-worker"]["depends_on"]["server"]["condition"] == "service_healthy"

    server_mb = _parse_memory_mb(services["server"]["mem_limit"])
    worker_mb = _parse_memory_mb(services["pipeline-worker"]["mem_limit"])
    tests_mb = _parse_memory_mb(services["tests"]["mem_limit"])
    assert server_mb == 512
    assert worker_mb == 2048
    assert tests_mb == 2048
    assert server_mb + worker_mb <= 2560

    assert _parse_memory_mb(services["server"]["deploy"]["resources"]["limits"]["memory"]) == 512
    assert _parse_memory_mb(services["pipeline-worker"]["deploy"]["resources"]["limits"]["memory"]) == 2048


@host_only
def test_compose_healthcheck_probes_the_api_each_service_uses() -> None:
    services = _compose()["services"]
    for name, service in services.items():
        api_url = (service.get("environment") or {}).get("PREFECT_API_URL")
        if not api_url:
            continue
        assert _service_healthcheck_api_url(service) == api_url, (
            f"{name} sets PREFECT_API_URL={api_url} but its healthcheck probes "
            f"{_service_healthcheck_api_url(service)!r}"
        )


@host_only
def test_compose_worker_wires_spill_volume_and_non_loopback_api() -> None:
    """127.0.0.1 inside pipeline-worker is not the server container."""
    worker = _compose()["services"]["pipeline-worker"]
    env = worker["environment"]
    assert not env["PREFECT_API_URL"].startswith("http://127.0.0.1")
    assert env["DELTA_CROPS_DUCKDB_MEMORY_LIMIT"] == "1024MB"
    assert env["DELTA_CROPS_DUCKDB_TEMP_DIR"] == "/tmp/duckdb_spill"
    assert any(str(vol).endswith(":/tmp/duckdb_spill") for vol in worker["volumes"])

    hc_test = worker["healthcheck"]["test"]
    assert hc_test.count("--deployment") == 1
    assert hc_test[hc_test.index("--deployment") + 1] == "delta-crop-lakehouse/scheduled-elt"


@host_only
def test_dockerfile_sets_the_test_image_marker_only_in_the_test_stage() -> None:
    text = _dockerfile()
    assert "DELTA_CROPS_IN_TEST_IMAGE=1" in _stage(text, "test")
    assert "DELTA_CROPS_IN_TEST_IMAGE" not in _stage(text, "runtime")
    assert "DELTA_CROPS_IN_TEST_IMAGE" not in _stage(text, "base")


@host_only
def test_github_workflows_are_valid_and_enforce_checks() -> None:
    ci = _workflow("ci.yml")
    e2e = _workflow("e2e-lakehouse.yml")

    ci_cmds = _workflow_commands(ci)
    assert "uv sync --frozen" in ci_cmds
    assert "ruff check src tests scripts" in ci_cmds
    assert "ruff format --check src tests scripts" in ci_cmds
    assert "--cov-fail-under=85" in ci_cmds
    assert "docker compose config -q" in ci_cmds

    e2e_cmds = _workflow_commands(e2e)
    assert "scripts/e2e_lakehouse.py" in e2e_cmds
    assert "scripts/verify_pruning.py" in e2e_cmds
    assert "scripts/verify_out_of_core.py" in e2e_cmds
    assert "--memory=2g" in e2e_cmds
    assert "--network=none" in e2e_cmds
    assert "delta_scan" in e2e_cmds


@host_only
def test_packaging_and_ci_files_contain_no_banned_terms() -> None:
    targets = [
        ROOT / "Dockerfile",
        ROOT / "docker-compose.yml",
        ROOT / ".github" / "workflows" / "ci.yml",
        ROOT / ".github" / "workflows" / "e2e-lakehouse.yml",
        ROOT / "tests" / "test_packaging.py",
    ]
    for path in targets:
        text = path.read_text(encoding="utf-8")
        match = _BANNED_PATTERN.search(text)
        assert match is None, f"banned term {match.group(0)!r} found in {path.relative_to(ROOT)}"


def test_only_the_docker_file_tests_are_host_only() -> None:
    """The skip marker must never be applied to a test that runs in the image."""
    module = sys.modules[__name__]
    marked = {
        name
        for name, obj in vars(module).items()
        if name.startswith("test_")
        and getattr(obj, "pytestmark", None)
        and any(mark.name == "skipif" for mark in obj.pytestmark)
    }
    assert marked == set(HOST_ONLY_TESTS), marked ^ set(HOST_ONLY_TESTS)
