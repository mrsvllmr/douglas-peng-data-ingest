"""Shared pytest fixtures for Google Ads Store Sales connector tests."""

import contextlib
import sys
from pathlib import Path

import pytest

# Make connector src importable without package prefix
CONNECTOR_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(CONNECTOR_DIR))


@pytest.fixture(scope="module", autouse=False)
def prefect_harness():
    """Provide a Prefect test harness with a local SQLite backend.

    Module-scoped to share one server per test file, reducing startup/teardown
    cycles when running under pytest-xdist (-n auto). Teardown exceptions are
    suppressed because Prefect's logging handler may fail to write to stdout
    after xdist closes the worker's I/O — this is harmless (the server has
    already stopped).
    """
    from prefect.testing.utilities import prefect_test_harness

    ctx = prefect_test_harness()
    ctx.__enter__()
    try:
        yield
    finally:
        with contextlib.suppress(Exception):
            ctx.__exit__(None, None, None)
