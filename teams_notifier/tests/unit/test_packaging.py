"""Unit tests for teams_notifier package metadata and distribution configuration."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pytest

import teams_notifier

_PYPROJECT = Path(__file__).parent.parent.parent / "pyproject.toml"


@pytest.mark.unit
def test_version_is_string() -> None:
    """Verify __version__ is a non-empty string."""
    assert isinstance(teams_notifier.__version__, str)
    assert teams_notifier.__version__ != ""


@pytest.mark.unit
def test_version_in_all() -> None:
    """Verify __version__ is exported in __all__."""
    assert "__version__" in teams_notifier.__all__


@pytest.mark.unit
def test_cli_entry_point_defined() -> None:
    """Verify the teams-notify CLI entry point is declared in pyproject.toml."""
    with _PYPROJECT.open("rb") as f:
        pyproject = tomllib.load(f)

    scripts = pyproject.get("project", {}).get("scripts", {})
    assert "teams-notify" in scripts, (
        "teams-notify CLI entry point not found in [project.scripts] — "
        "check teams_notifier/pyproject.toml"
    )
    assert scripts["teams-notify"] == "teams_notifier.cli:main"
