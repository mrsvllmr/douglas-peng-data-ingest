"""Generic Teams alert helper for Prefect flow state notifications.

This module is the single source of truth in git and is copied into each
connector's Docker directory at build time (see Dockerfiles). Connectors import
it via the bare import: ``from alert import send_msteams_notification``.

Example:
    Wire up as Prefect ``on_failure`` and ``on_crashed`` hooks in a connector's
    ``main.py``::

        from alert import send_msteams_notification

        @flow(
            name="my-flow",
            on_failure=[send_msteams_notification("my_connector", event="failure")],
            on_crashed=[send_msteams_notification("my_connector", event="crash")],
        )
        def my_flow(config: MyConfig):
            ...

"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

import prefect.runtime.deployment
import prefect.runtime.flow_run
from prefect.settings import get_current_settings
from teams_notifier import TeamsNotifierError, send_card

if TYPE_CHECKING:
    from collections.abc import Callable

    from prefect import Flow
    from prefect.client.schemas.objects import FlowRun, State

logger = logging.getLogger(__name__)

TEMPLATE_PATH = Path(__file__).parent / "templates" / "flow_failure_alert.json"
ALERT_EVENT_CONFIG: dict[str, dict[str, str]] = {
    "failure": {
        "title": "[DIF] Connector Flow Failed",
        "style": "attention",
        "color": "Attention",
        "verb": "failed",
    },
    "crash": {
        "title": "[DIF] Connector Flow Crashed",
        "style": "warning",
        "color": "Warning",
        "verb": "crashed",
    },
}


class TeamsUserMentions(BaseModel):
    """Define a Teams user mention for flow state notifications.

    Represents a user to be mentioned in Teams alert messages.

    Attributes:
        id (str): The user's UPN (User Principal Name) or email address.
        name (str): The user's display name.

    """

    id: str = Field(..., description="User UPN or email address")
    name: str = Field(..., description="User display name")


def send_flow_alert(
    *,
    webhook_url: str,
    notify_users: list[dict[str, str]],
    connector_name: str,
    event: Literal["failure", "crash"] = "failure",
    error_details: str | None = None,
) -> dict[str, Any] | None:
    """Send a Teams Adaptive Card alert when a Prefect flow run enters a terminal state.

    Extracts flow run context from the Prefect runtime and sends an Adaptive
    Card to the configured Teams webhook. Catches and logs ``TeamsNotifierError``
    without re-raising so that an alert failure never masks the original flow event.

    Args:
        webhook_url: Incoming Webhook URL for the Teams channel. If empty, the
            function returns ``None`` without sending (safe no-op for dev/test).
        notify_users: List of user dicts with ``id`` (UPN) and ``name`` keys.
            Used for ``@mention`` entries in the Adaptive Card.
        connector_name: Human-readable connector identifier
            (e.g. ``"message_broker_dlt"``).
        event: Either ``"failure"`` or ``"crash"``. Controls the card title,
            container style, text colour, and error message verb.
        error_details: Optional extra context to include in the card (e.g. a
            connector-specific error summary from a ``try/except`` block).

    Returns:
        Response dict from ``teams_notifier.send_card`` (``status_code``,
        ``success``, ``retries``) or ``None`` if ``webhook_url`` is empty or
        an error occurred.

    """
    if not webhook_url:
        logger.debug(
            "teams_webhook_url is empty — skipping Teams alert for %s",
            connector_name,
        )
        return None

    try:
        prefect_ui_base_url = (
            get_current_settings().api.url or "https://prefect.svc.dglecom.net"
        )

        flow_run_id = prefect.runtime.flow_run.id
        flow_run_name = prefect.runtime.flow_run.name
        flow_name = prefect.runtime.flow_run.flow_name
        deployment_name = prefect.runtime.deployment.name
        scheduled_start_time = prefect.runtime.flow_run.scheduled_start_time

        now = datetime.now(tz=UTC)
        if scheduled_start_time:
            elapsed = now - scheduled_start_time
            total_seconds = int(elapsed.total_seconds())
            hours, remainder = divmod(total_seconds, 3600)
            minutes, seconds = divmod(remainder, 60)
            duration = (
                f"{hours}h {minutes}m {seconds}s" if hours else f"{minutes}m {seconds}s"
            )
            start_time_str = scheduled_start_time.strftime("%Y-%m-%d %H:%M:%S UTC")
        else:
            duration = "N/A"
            start_time_str = "N/A"

        flow_run_url = (
            f"{prefect_ui_base_url.removesuffix('/api')}/runs/flow-run/{flow_run_id}"
            if flow_run_id
            else prefect_ui_base_url
        )

        # Derive environment from deployment name suffix
        environment = _infer_environment(deployment_name or "")

        event_cfg = ALERT_EVENT_CONFIG[event]

        variables: dict[str, Any] = {
            "alert_title": event_cfg["title"],
            "alert_style": event_cfg["style"],
            "alert_color": event_cfg["color"],
            "deployment_name": deployment_name or "unknown",
            "flow_name": flow_name or flow_run_name or "unknown",
            "connector_name": connector_name,
            "environment": environment,
            "start_time": start_time_str,
            "duration": duration,
            "error_message": f"Flow run '{flow_run_name}' {event_cfg['verb']}.",
            "error_details": error_details,
            "notify_users": notify_users or [],
            "prefect_ui_url": flow_run_url,
        }

        return send_card(
            webhook_url=webhook_url,
            template_path=TEMPLATE_PATH,
            variables=variables,
        )
    except TeamsNotifierError:
        logger.exception(
            "Failed to send Teams alert for connector '%s'",
            connector_name,
        )
        return None
    except Exception:
        logger.exception(
            "Unexpected error while building Teams alert for connector '%s'",
            connector_name,
        )
        return None


def _infer_environment(deployment_name: str) -> str:
    """Infer the environment label from the deployment name.

    Args:
        deployment_name: Prefect deployment name (e.g. ``"my_connector_prod"``).

    Returns:
        One of ``"PROD"``, ``"QA"``, ``"DEV"``, or ``"unknown"``.

    """
    name = deployment_name.lower()
    if name.endswith("_prod"):
        return "PROD"
    if name.endswith("_qa"):
        return "QA"
    if name.startswith("test_"):
        return "DEV"
    return "unknown"


def _resolve_teams_params(
    parameters: dict[str, Any],
) -> tuple[str, list[dict[str, str]]]:
    """Extract Teams notification parameters from flow run parameters.

    Look for ``teams_webhook_url`` and ``teams_user_mentions`` in the
    serialised flow-run parameters.  Checks a nested ``config`` dict first
    (single-config-object pattern), then falls back to top-level keys
    (multi-parameter pattern).

    Args:
        parameters: Serialised flow-run parameters dict
            (``FlowRun.parameters``).

    Returns:
        Tuple of ``(webhook_url, notify_users)`` with safe defaults when
        the keys are absent.

    """
    config = parameters.get("config")
    if isinstance(config, dict):
        webhook_url = config.get("teams_webhook_url", "")
        notify_users = config.get("teams_user_mentions", [])
        if webhook_url:
            return webhook_url, notify_users

    webhook_url = parameters.get("teams_webhook_url", "")
    notify_users = parameters.get("teams_user_mentions", [])
    return webhook_url, notify_users


def send_msteams_notification(
    connector_name: str,
    *,
    event: Literal["failure", "crash"],
) -> Callable:
    """Create a Prefect ``on_failure`` or ``on_crashed`` hook that sends a Teams alert.

    Return a closure with *connector_name* and *event* baked in so that connectors
    can wire up failure and crash notifications without boilerplate::

        @flow(
            name="my-flow",
            on_failure=[send_msteams_notification("my_connector", event="failure")],
            on_crashed=[send_msteams_notification("my_connector", event="crash")],
        )
        def my_flow(config: MyConfig):
            ...

    The hook resolves ``teams_webhook_url`` and ``teams_user_mentions``
    from the serialised flow-run parameters (see
    :func:`_resolve_teams_params`).

    Args:
        connector_name: Human-readable connector identifier
            (e.g. ``"message_broker_dlt"``).
        event: Either ``"failure"`` or ``"crash"``. Pass ``"failure"`` when
            registering the ``on_failure`` hook and ``"crash"`` when registering
            the ``on_crashed`` hook so the Teams card reflects the correct state.

    Returns:
        A Prefect ``on_failure`` or ``on_crashed`` hook function.

    """

    def hook(flow: Flow, run: FlowRun, state: State) -> None:  # noqa: ARG001
        try:
            from prefect.logging.loggers import flow_run_logger

            webhook_url, notify_users = _resolve_teams_params(run.parameters)

            response = send_flow_alert(
                webhook_url=webhook_url,
                notify_users=notify_users,
                connector_name=connector_name,
                event=event,
            )

            if response:
                hook_logger = flow_run_logger(run, flow)
                hook_logger.info(
                    "Teams Adaptive Card sent: success=%s, status_code=%s, retries=%s.",
                    response["success"],
                    response["status_code"],
                    response["retries"],
                )
            else:
                logger.warning(
                    "Teams alert not sent for connector '%s' "
                    "(webhook_url resolved to '%s')",
                    connector_name,
                    webhook_url if webhook_url else "<empty>",
                )
        except Exception:
            logger.exception(
                "Unhandled error in Teams alert hook for connector '%s'",
                connector_name,
            )

    return hook
