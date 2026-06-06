"""Shared fixtures and helpers for MongoDB Gift Card Archive connector tests."""

from __future__ import annotations

import sys
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING

import pytest

from prefect.testing.utilities import prefect_test_harness as prefect_test_harness_ctx

if TYPE_CHECKING:
    from collections.abc import Iterator

CONNECTOR_DIR = Path(__file__).resolve().parents[1]

# Ensure the connector directory is on sys.path so that bundled local packages
# (e.g. mongodb/) are importable during tests, matching Prefect's runtime behaviour.
if str(CONNECTOR_DIR) not in sys.path:
    sys.path.insert(0, str(CONNECTOR_DIR))


def _load_module(module_name: str, module_path: Path) -> ModuleType:
    spec = spec_from_file_location(module_name, module_path)
    if spec is None or spec.loader is None:
        msg = f"Could not load module {module_name} from {module_path}"
        raise RuntimeError(msg)

    module = module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _install_alert_stub() -> None:
    alert_module = ModuleType("alert")

    def send_msteams_notification(*_args: object, **_kwargs: object) -> object:
        def _hook(*_hook_args: object, **_hook_kwargs: object) -> None:
            return None

        return _hook

    alert_module.send_msteams_notification = send_msteams_notification
    sys.modules["alert"] = alert_module


def load_connector_module(
    module_name: str,
    relative_path: str,
    *,
    prerequisite_modules: tuple[tuple[str, str], ...] = (),
) -> ModuleType:
    """Load a connector module from file, optionally loading prerequisites first."""
    _install_alert_stub()

    for prerequisite_name, prerequisite_path in prerequisite_modules:
        _load_module(prerequisite_name, CONNECTOR_DIR / prerequisite_path)

    return _load_module(module_name, CONNECTOR_DIR / relative_path)


@pytest.fixture(autouse=True, scope="session")
def prefect_test_harness() -> Iterator[None]:
    """Run connector tests inside Prefect's temporary test harness."""
    with prefect_test_harness_ctx():
        yield
