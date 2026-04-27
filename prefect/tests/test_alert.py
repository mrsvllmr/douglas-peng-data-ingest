"""Unit tests for the shared alert module (prefect/alert.py).

Tests mock both ``teams_notifier.send_card`` and ``prefect.runtime`` attributes
to verify the alert function behaviour without any external dependencies.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from unittest.mock import MagicMock

# alert.py lives at prefect/alert.py — add prefect/ to sys.path so bare import works
sys.path.insert(0, str(Path(__file__).parent.parent))

import alert

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_NOTIFY_USERS: list[dict[str, str]] = [
    {"id": "alice@douglas.de", "name": "Alice"},
    {"id": "bob@douglas.de", "name": "Bob"},
]
_WEBHOOK = "https://teams.example.com/webhook/test"
_SUCCESS_RESPONSE = {"status_code": 200, "success": True, "retries": 0}

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def patch_runtime(mocker: MagicMock):
    """Return a helper that patches all prefect.runtime attributes at once."""

    def _patch(
        *,
        flow_run_id: str = "run-abc-123",
        flow_run_name: str = "tricky-tapir",
        flow_name: str = "my-flow",
        deployment_name: str = "my_connector_prod",
        scheduled_start_time: datetime | None = None,
    ) -> None:
        start = scheduled_start_time or (datetime.now(tz=UTC) - timedelta(minutes=5))
        mocker.patch("prefect.runtime.flow_run.id", flow_run_id)
        mocker.patch("prefect.runtime.flow_run.name", flow_run_name)
        mocker.patch("prefect.runtime.flow_run.flow_name", flow_name)
        mocker.patch("prefect.runtime.flow_run.scheduled_start_time", start)
        mocker.patch("prefect.runtime.deployment.name", deployment_name)

    return _patch


# ---------------------------------------------------------------------------
# send_flow_alert — happy path
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_send_flow_alert_calls_send_card(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify send_card is called with correct webhook URL, template, and variables."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime(deployment_name="my_connector_prod")

    result = alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=_NOTIFY_USERS,
        connector_name="my_connector",
        event="failure",
    )

    assert result == _SUCCESS_RESPONSE
    mock_send.assert_called_once()
    call_kwargs = mock_send.call_args.kwargs
    assert call_kwargs["webhook_url"] == _WEBHOOK
    assert call_kwargs["template_path"].name == "flow_failure_alert.json"
    variables = call_kwargs["variables"]
    assert variables["connector_name"] == "my_connector"
    assert variables["deployment_name"] == "my_connector_prod"
    assert variables["environment"] == "PROD"
    assert variables["notify_users"] == _NOTIFY_USERS
    assert "prefect_ui_url" in variables
    assert variables["alert_title"] == "[DIF] Connector Flow Failed"
    assert variables["alert_style"] == "attention"
    assert variables["alert_color"] == "Attention"


@pytest.mark.unit
def test_send_flow_alert_with_error_details(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify error_details is passed through to the template variables."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime()

    alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=_NOTIFY_USERS,
        connector_name="my_connector",
        event="failure",
        error_details="SnowflakeError: connection timeout after 30s",
    )

    variables = mock_send.call_args.kwargs["variables"]
    assert variables["error_details"] == "SnowflakeError: connection timeout after 30s"


@pytest.mark.unit
def test_send_flow_alert_prefect_ui_url_contains_flow_run_id(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify the Prefect UI URL includes the flow run ID."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime(flow_run_id="run-xyz-789")

    alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=[],
        connector_name="my_connector",
        event="failure",
    )

    variables = mock_send.call_args.kwargs["variables"]
    assert "run-xyz-789" in variables["prefect_ui_url"]


# ---------------------------------------------------------------------------
# send_flow_alert — error handling
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_send_flow_alert_handles_notifier_error(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify TeamsNotifierError is caught and returns None without re-raising."""
    from teams_notifier import TeamsNotifierError

    mocker.patch("alert.send_card", side_effect=TeamsNotifierError("webhook failed"))
    patch_runtime()

    result = alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=_NOTIFY_USERS,
        connector_name="my_connector",
        event="failure",
    )

    assert result is None


@pytest.mark.unit
def test_send_flow_alert_empty_webhook_skips_send(
    mocker: MagicMock,
) -> None:
    """Verify an empty webhook_url is a safe no-op — send_card is never called."""
    mock_send = mocker.patch("alert.send_card")

    result = alert.send_flow_alert(
        webhook_url="",
        notify_users=_NOTIFY_USERS,
        connector_name="my_connector",
        event="failure",
    )

    assert result is None
    mock_send.assert_not_called()


# ---------------------------------------------------------------------------
# send_flow_alert — event config
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_send_flow_alert_failure_event_sets_correct_card_variables(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify event='failure' produces failure-specific card variables."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime(flow_run_name="tricky-tapir")

    alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=[],
        connector_name="my_connector",
        event="failure",
    )

    variables = mock_send.call_args.kwargs["variables"]
    assert variables["alert_title"] == "[DIF] Connector Flow Failed"
    assert variables["alert_style"] == "attention"
    assert variables["alert_color"] == "Attention"
    assert "failed" in variables["error_message"]


@pytest.mark.unit
def test_send_flow_alert_crash_event_sets_correct_card_variables(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify event='crash' produces crash-specific card variables."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime(flow_run_name="tricky-tapir")

    alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=[],
        connector_name="my_connector",
        event="crash",
    )

    variables = mock_send.call_args.kwargs["variables"]
    assert variables["alert_title"] == "[DIF] Connector Flow Crashed"
    assert variables["alert_style"] == "warning"
    assert variables["alert_color"] == "Warning"
    assert "crashed" in variables["error_message"]


# ---------------------------------------------------------------------------
# send_flow_alert — runtime context fallbacks
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_send_flow_alert_without_scheduled_start_time(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify graceful fallback when scheduled_start_time is None."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime()
    # Override to None specifically (the fixture sets a default non-None value)
    mocker.patch("prefect.runtime.flow_run.scheduled_start_time", None)

    result = alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=[],
        connector_name="my_connector",
        event="failure",
    )

    assert result is not None
    variables = mock_send.call_args.kwargs["variables"]
    assert variables["start_time"] == "N/A"
    assert variables["duration"] == "N/A"


@pytest.mark.unit
def test_send_flow_alert_empty_notify_users(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify an empty notify_users list results in an empty list in variables."""
    mock_send = mocker.patch("alert.send_card", return_value=_SUCCESS_RESPONSE)
    patch_runtime()

    alert.send_flow_alert(
        webhook_url=_WEBHOOK,
        notify_users=[],
        connector_name="my_connector",
        event="failure",
    )

    variables = mock_send.call_args.kwargs["variables"]
    assert variables["notify_users"] == []


# ---------------------------------------------------------------------------
# _infer_environment
# ---------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    ("deployment_name", "expected"),
    [
        ("my_connector_prod", "PROD"),
        ("my_connector_qa", "QA"),
        ("test_my_connector", "DEV"),
        ("my_connector", "unknown"),
        ("", "unknown"),
        ("MY_CONNECTOR_PROD", "PROD"),  # case-insensitive: lowercased before check
    ],
    ids=["prod", "qa", "test_prefix", "no_suffix", "empty", "uppercase"],
)
def test_infer_environment(deployment_name: str, expected: str) -> None:
    """Verify environment inference from deployment name."""
    assert alert._infer_environment(deployment_name) == expected


# ---------------------------------------------------------------------------
# _resolve_teams_params
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_resolve_teams_params_from_nested_config() -> None:
    """Extract Teams params from a nested ``config`` dict."""
    parameters = {
        "config": {
            "teams_webhook_url": _WEBHOOK,
            "teams_user_mentions": _NOTIFY_USERS,
        },
    }

    webhook_url, notify_users = alert._resolve_teams_params(parameters)

    assert webhook_url == _WEBHOOK
    assert notify_users == _NOTIFY_USERS


@pytest.mark.unit
def test_resolve_teams_params_from_top_level() -> None:
    """Fall back to top-level keys when ``config`` is absent."""
    parameters = {
        "teams_webhook_url": _WEBHOOK,
        "teams_user_mentions": _NOTIFY_USERS,
    }

    webhook_url, notify_users = alert._resolve_teams_params(parameters)

    assert webhook_url == _WEBHOOK
    assert notify_users == _NOTIFY_USERS


@pytest.mark.unit
def test_resolve_teams_params_top_level_when_config_has_no_webhook() -> None:
    """Fall back to top-level when nested config exists but has no webhook."""
    parameters = {
        "config": {"some_other_key": "value"},
        "teams_webhook_url": _WEBHOOK,
        "teams_user_mentions": _NOTIFY_USERS,
    }

    webhook_url, notify_users = alert._resolve_teams_params(parameters)

    assert webhook_url == _WEBHOOK
    assert notify_users == _NOTIFY_USERS


@pytest.mark.unit
def test_resolve_teams_params_missing_returns_defaults() -> None:
    """Return safe defaults when no Teams params are found."""
    webhook_url, notify_users = alert._resolve_teams_params({})

    assert webhook_url == ""
    assert notify_users == []


@pytest.mark.unit
def test_resolve_teams_params_config_not_a_dict() -> None:
    """Handle non-dict ``config`` gracefully (e.g. a string)."""
    parameters = {
        "config": "not-a-dict",
        "teams_webhook_url": _WEBHOOK,
        "teams_user_mentions": _NOTIFY_USERS,
    }

    webhook_url, notify_users = alert._resolve_teams_params(parameters)

    assert webhook_url == _WEBHOOK
    assert notify_users == _NOTIFY_USERS


# ---------------------------------------------------------------------------
# send_msteams_notification
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_send_msteams_notification_sends_alert(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify the factory-created hook calls send_flow_alert correctly."""
    mock_send = mocker.patch(
        "alert.send_flow_alert",
        return_value=_SUCCESS_RESPONSE,
    )
    mock_logger = mocker.MagicMock()
    mocker.patch("prefect.logging.loggers.flow_run_logger", return_value=mock_logger)
    patch_runtime()

    hook = alert.send_msteams_notification("my_connector", event="failure")

    mock_run = mocker.MagicMock()
    mock_run.parameters = {
        "config": {
            "teams_webhook_url": _WEBHOOK,
            "teams_user_mentions": _NOTIFY_USERS,
        },
    }
    mock_flow = mocker.MagicMock()
    mock_state = mocker.MagicMock()

    hook(mock_flow, mock_run, mock_state)

    mock_send.assert_called_once_with(
        webhook_url=_WEBHOOK,
        notify_users=_NOTIFY_USERS,
        connector_name="my_connector",
        event="failure",
    )
    mock_logger.info.assert_called_once()


@pytest.mark.unit
def test_send_msteams_notification_no_webhook_no_crash(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify the hook does not crash when no Teams params are present."""
    mock_send = mocker.patch(
        "alert.send_flow_alert",
        return_value=None,
    )
    patch_runtime()

    hook = alert.send_msteams_notification("my_connector", event="failure")

    mock_run = mocker.MagicMock()
    mock_run.parameters = {"config": {"dataset_name": "foo"}}
    mock_flow = mocker.MagicMock()
    mock_state = mocker.MagicMock()

    hook(mock_flow, mock_run, mock_state)

    mock_send.assert_called_once_with(
        webhook_url="",
        notify_users=[],
        connector_name="my_connector",
        event="failure",
    )


@pytest.mark.unit
def test_send_msteams_notification_bakes_in_connector_name(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify the factory bakes in the correct connector_name."""
    mock_send = mocker.patch(
        "alert.send_flow_alert",
        return_value=None,
    )
    patch_runtime()

    hook = alert.send_msteams_notification("adobe_analytics_dlt", event="failure")

    mock_run = mocker.MagicMock()
    mock_run.parameters = {}
    mock_flow = mocker.MagicMock()
    mock_state = mocker.MagicMock()

    hook(mock_flow, mock_run, mock_state)

    assert mock_send.call_args.kwargs["connector_name"] == "adobe_analytics_dlt"


@pytest.mark.unit
def test_send_msteams_notification_no_log_when_no_response(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify the hook does not log when send_flow_alert returns None."""
    mocker.patch(
        "alert.send_flow_alert",
        return_value=None,
    )
    mock_flow_run_logger = mocker.patch("prefect.logging.loggers.flow_run_logger")
    patch_runtime()

    hook = alert.send_msteams_notification("my_connector", event="failure")

    mock_run = mocker.MagicMock()
    mock_run.parameters = {}
    mock_flow = mocker.MagicMock()
    mock_state = mocker.MagicMock()

    hook(mock_flow, mock_run, mock_state)

    mock_flow_run_logger.assert_not_called()


@pytest.mark.unit
def test_send_msteams_notification_passes_crash_event(
    mocker: MagicMock,
    patch_runtime,
) -> None:
    """Verify the factory bakes in event='crash' when requested."""
    mock_send = mocker.patch(
        "alert.send_flow_alert",
        return_value=None,
    )
    patch_runtime()

    hook = alert.send_msteams_notification("my_connector", event="crash")

    mock_run = mocker.MagicMock()
    mock_run.parameters = {
        "config": {
            "teams_webhook_url": _WEBHOOK,
            "teams_user_mentions": _NOTIFY_USERS,
        },
    }
    mock_flow = mocker.MagicMock()
    mock_state = mocker.MagicMock()

    hook(mock_flow, mock_run, mock_state)

    assert mock_send.call_args.kwargs["event"] == "crash"
