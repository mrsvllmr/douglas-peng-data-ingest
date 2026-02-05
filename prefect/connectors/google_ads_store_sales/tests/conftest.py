"""Shared pytest fixtures for Google Ads Store Sales connector tests."""

import sys
from pathlib import Path

import pytest

# Make connector src importable without package prefix
CONNECTOR_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(CONNECTOR_DIR))


@pytest.fixture(autouse=False)
def prefect_harness():
    """Provide a Prefect test harness with a local SQLite backend."""
    from prefect.testing.utilities import prefect_test_harness

    with prefect_test_harness():
        yield
