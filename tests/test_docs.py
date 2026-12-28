"""Documentation, Makefile, and third-party attribution tests.

Verify that README.md, docs/, and Makefile stay aligned with the codebase,
keep required third-party attributions intact, and have no broken relative links.
"""

from __future__ import annotations

import os
import re
import tomllib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
README = ROOT / "README.md"
ARCHITECTURE = ROOT / "docs" / "architecture.md"
DESIGN_NOTES = ROOT / "docs" / "design-notes.md"
LIMITATIONS = ROOT / "docs" / "limitations.md"
MAKEFILE = ROOT / "Makefile"
PYPROJECT = ROOT / "pyproject.toml"
LICENSE_FILE = ROOT / "LICENSE"

IN_TEST_IMAGE = os.environ.get("DELTA_CROPS_IN_TEST_IMAGE") == "1"

pytestmark = pytest.mark.skipif(
    IN_TEST_IMAGE,
    reason="reads repository-root docs and Makefile excluded from the container test image",
)


def _markdown_targets(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    return re.findall(r"\]\(([^)\s]+)\)", text)


def _makefile_targets(text: str) -> set[str]:
    return set(re.findall(r"^([a-zA-Z0-9_-]+):", text, flags=re.MULTILINE))


def test_required_data_attributions_are_present() -> None:
    text = README.read_text(encoding="utf-8")
    required = [
        "ESA WorldCover 10 m 2021 v200",
        "© ESA WorldCover project 2021",
        "Contains modified Copernicus Sentinel data (2021)",
        "CC BY 4.0",
        "Weather data by Open-Meteo.com",
        "https://creativecommons.org/licenses/by/4.0/",
        "https://esa-worldcover.org/en/data-access",
        "https://open-meteo.com/",
    ]
    missing = [phrase for phrase in required if phrase not in text]
    assert not missing, f"README is missing required attribution text: {missing}"


def test_relative_markdown_links_resolve() -> None:
    broken: list[str] = []
    for document in (README, ARCHITECTURE, DESIGN_NOTES, LIMITATIONS):
        assert document.is_file(), f"missing documentation file: {document.relative_to(ROOT)}"
        for target in _markdown_targets(document):
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            candidate = (document.parent / target.split("#", 1)[0]).resolve()
            if not candidate.exists():
                broken.append(f"{document.relative_to(ROOT)} -> {target}")
    assert not broken, f"broken relative links: {broken}"


def test_readme_documents_lakehouse_benchmarks_stack_and_commands() -> None:
    readme = README.read_text(encoding="utf-8")
    pyproject = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    deps = pyproject["project"]["dependencies"] + pyproject["project"]["optional-dependencies"]["dev"]
    pinned = {}
    for entry in deps:
        if "==" in entry:
            pkg, version = entry.split("==", 1)
            pinned[pkg.split("[", 1)[0]] = version

    for pkg in ("deltalake", "duckdb", "pyarrow", "pandera", "prefect", "pandas", "numpy", "pytest", "ruff"):
        assert pinned[pkg] in readme, f"README missing pinned {pkg} version {pinned[pkg]}"

    required_phrases = [
        "docs/architecture.md",
        "docs/design-notes.md",
        "docs/limitations.md",
        "scripts/verify_out_of_core.py",
        "scripts/verify_pruning.py",
        "scripts/e2e_lakehouse.py",
        "scripts/gold_regression.py",
        "2560m",
        "replaceWhere",
        "make setup",
        "make lint",
        "make test",
        "make verify-spill",
        "make verify-pruning",
        "make verify-e2e",
        "make verify-all",
        "make docker-build",
        "make docker-test",
    ]
    missing = [phrase for phrase in required_phrases if phrase not in readme]
    assert not missing, f"README missing expected lakehouse content: {missing}"


def test_design_notes_cover_architecture_and_runtime_edge_cases() -> None:
    text = DESIGN_NOTES.read_text(encoding="utf-8")
    required_topics = [
        "replaceWhere",
        "2560",
        "INSTALL delta",
        "uint8",
        "int16",
        "string_view",
        "TEMP VIEW",
        "ResourceInUseException",
        "to_arrow_table()",
        "pandera.pandas",
        "ArrowDtype",
        "NON_FINITE_VALUE",
        "maintenance_action",
        "EXPLAIN (ANALYZE, FORMAT JSON)",
        "preserve_insertion_order",
    ]
    missing = [topic for topic in required_topics if topic not in text]
    assert not missing, f"docs/design-notes.md missing expected technical topics: {missing}"
    assert "leave-one-year-out" in text.lower()


def test_makefile_defines_lakehouse_workflow_targets() -> None:
    text = MAKEFILE.read_text(encoding="utf-8")
    targets = _makefile_targets(text)
    expected = {
        "setup",
        "sync",
        "lint",
        "format",
        "test",
        "verify-spill",
        "verify-pruning",
        "verify-e2e",
        "verify-regression",
        "verify-all",
        "docker-build",
        "docker-up",
        "docker-down",
        "docker-test",
    }
    missing = sorted(expected - targets)
    assert not missing, f"Makefile missing targets: {missing}"
    assert "UV ?= uv" in text
    assert "sync --frozen --extra dev" in text
    assert "--cov=delta_crops --cov-fail-under=85" in text
    assert "--memory=2g --cpus=2 --network=none" in text


def test_licence_is_declared_and_linked() -> None:
    assert LICENSE_FILE.is_file()
    licence = LICENSE_FILE.read_text(encoding="utf-8")
    assert licence.startswith("MIT License")
    readme = README.read_text(encoding="utf-8")
    assert "MIT License" in readme
    assert "(LICENSE)" in readme
