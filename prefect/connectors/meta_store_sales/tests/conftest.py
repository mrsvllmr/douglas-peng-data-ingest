"""Pytest configuration for meta_store_sales tests.

Adds the connector directory to sys.path so tests can use simple imports
like 'from models import MetaEvent' instead of absolute imports.
"""

import contextlib
import os
import sys
from collections.abc import Generator
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from prefect.testing.utilities import prefect_test_harness

# Set required environment variables to prevent collection errors
# These are needed when project-level blocks.py is accidentally imported
os.environ.setdefault("PREFECT_ACR_USER", "test_user")
os.environ.setdefault("PREFECT_ACR_PASSWORD", "test_password")
os.environ.setdefault("PREFECT_ACR_REPO_URL", "test.azurecr.io")
os.environ.setdefault("PREFECT_GAR_REPO_URL", "test-docker.pkg.dev")

# Add the connector directory to sys.path
connector_dir = Path(__file__).parents[1]
sys.path.insert(0, str(connector_dir))


@pytest.fixture(autouse=False, scope="session")
def prefect_test_fixture() -> Generator[None, None, None]:
    """Provide temporary local Prefect test environment.

    Not used (autouse=False) because all tests call tasks/flows via .fn(),
    bypassing Prefect's runtime — no server is needed. The suppress_prefect_logger
    fixture handles get_run_logger() for all tests automatically.
    """
    ctx = prefect_test_harness()
    ctx.__enter__()
    try:
        yield
    finally:
        with contextlib.suppress(Exception):
            ctx.__exit__(None, None, None)


@pytest.fixture(autouse=True)
def suppress_prefect_logger(mocker: MagicMock) -> Generator[MagicMock, None, None]:
    """Patch get_run_logger to avoid MissingContextError.

    When tasks/flows are called via .fn() outside a Prefect runtime context,
    get_run_logger() raises MissingContextError. Patching at the module-level
    bound name prevents this in unit tests.
    """
    mock_logger = MagicMock()
    # Patch at module-level (imported at module load time)
    mocker.patch("main.get_run_logger", return_value=mock_logger)
    # Patch prefect package directly for lazy imports (e.g. state.py)
    mocker.patch("prefect.get_run_logger", return_value=mock_logger)
    return mock_logger
