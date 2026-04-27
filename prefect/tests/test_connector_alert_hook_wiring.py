"""Structural tests verifying every connector flow wires Teams alert hooks correctly.

These tests parse connector entrypoint source files to assert that:
- ``send_msteams_notification`` is imported from ``alert``
- Both ``on_failure`` and ``on_crashed`` hooks are registered using ``event="failure"``
  and ``event="crash"`` respectively

No connector imports are performed — source text inspection keeps these tests fast
and free from connector runtime dependencies.
"""

from __future__ import annotations

from pathlib import Path

import pytest

# All known connector flow entrypoint files relative to the repository root.
# geocoding is the only connector whose flow lives outside of main.py.
_CONNECTOR_ENTRYPOINTS: list[str] = [
    "prefect/connectors/adjust/main.py",
    "prefect/connectors/adobe_analytics_dlt/main.py",
    "prefect/connectors/adtriba/main.py",
    "prefect/connectors/asb_online_couponing/main.py",
    "prefect/connectors/azure_blob/main.py",
    "prefect/connectors/bigquery_emarsys/main.py",
    "prefect/connectors/criteo/main.py",
    "prefect/connectors/epay/main.py",
    "prefect/connectors/funnel/main.py",
    "prefect/connectors/geocoding/pipeline.py",
    "prefect/connectors/google_ads_store_sales/main.py",
    "prefect/connectors/message_broker_dlt/main.py",
    "prefect/connectors/meta_store_sales/main.py",
    "prefect/connectors/tagetik/main.py",
    "prefect/connectors/zenloop/main.py",
]

_REPO_ROOT = Path(__file__).parents[2]


def _connector_id(entrypoint: str) -> str:
    """Return a short human-readable ID from the entrypoint path."""
    parts = entrypoint.split("/")
    # e.g. "prefect/connectors/adjust/main.py" -> "adjust"
    return parts[-2]


@pytest.mark.unit
@pytest.mark.parametrize(
    "entrypoint",
    _CONNECTOR_ENTRYPOINTS,
    ids=[_connector_id(p) for p in _CONNECTOR_ENTRYPOINTS],
)
def test_connector_imports_send_msteams_notification(entrypoint: str) -> None:
    """Verify every connector entrypoint imports send_msteams_notification from alert."""  # noqa: E501
    source = (_REPO_ROOT / entrypoint).read_text()
    assert "from alert import send_msteams_notification" in source, (
        f"{entrypoint} must contain 'from alert import send_msteams_notification'"
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "entrypoint",
    _CONNECTOR_ENTRYPOINTS,
    ids=[_connector_id(p) for p in _CONNECTOR_ENTRYPOINTS],
)
def test_connector_registers_failure_hook(entrypoint: str) -> None:
    """Verify every connector flow registers an on_failure hook with event='failure'."""
    source = (_REPO_ROOT / entrypoint).read_text()
    has_failure = 'event="failure"' in source or "event='failure'" in source
    assert has_failure, (
        f"{entrypoint} must register on_failure with "
        "send_msteams_notification(..., event='failure')"
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "entrypoint",
    _CONNECTOR_ENTRYPOINTS,
    ids=[_connector_id(p) for p in _CONNECTOR_ENTRYPOINTS],
)
def test_connector_registers_crash_hook(entrypoint: str) -> None:
    """Verify every connector flow registers an on_crashed hook with event='crash'."""
    source = (_REPO_ROOT / entrypoint).read_text()
    has_crash = 'event="crash"' in source or "event='crash'" in source
    assert has_crash, (
        f"{entrypoint} must register on_crashed with "
        "send_msteams_notification(..., event='crash')"
    )
