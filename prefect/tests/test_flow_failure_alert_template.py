"""Unit tests for the flow_failure_alert.json Adaptive Card template.

Tests use ``teams_notifier.TemplateRenderer`` directly to render the template
and verify the output structure without any network calls.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from teams_notifier import TemplateRenderer

_TEMPLATE_PATH = Path(__file__).parents[1] / "templates" / "flow_failure_alert.json"

_BASE_VARIABLES = {
    "alert_title": "[DIF] Connector Flow Failed",
    "alert_style": "attention",
    "alert_color": "Attention",
    "deployment_name": "my_connector_prod",
    "flow_name": "my-flow",
    "connector_name": "my_connector",
    "environment": "PROD",
    "start_time": "2026-03-30 10:00:00 UTC",
    "duration": "5m 12s",
    "error_message": "Flow run 'my-run' failed.",
    "error_details": None,
    "notify_users": [
        {"id": "alice@douglas.de", "name": "Alice"},
        {"id": "bob@douglas.de", "name": "Bob"},
    ],
    "prefect_ui_url": "https://prefect.svc.dglecom.net/flow-runs/flow-run/run-abc-123",
}


@pytest.mark.unit
def test_template_renders_valid_json_with_all_variables() -> None:
    """Template renders to valid JSON when all variables are provided."""
    renderer = TemplateRenderer()
    card = renderer.render(_TEMPLATE_PATH, _BASE_VARIABLES)
    assert isinstance(card, dict), "Expected a dict from the rendered template"


@pytest.mark.unit
def test_template_renders_valid_json_without_error_details() -> None:
    """Template renders correctly when error_details is None."""
    renderer = TemplateRenderer()
    variables = {**_BASE_VARIABLES, "error_details": None}
    card = renderer.render(_TEMPLATE_PATH, variables)
    assert isinstance(card, dict)
    card_str = json.dumps(card)
    assert "Connector Error Details" not in card_str


@pytest.mark.unit
def test_template_includes_error_details_when_provided() -> None:
    """Template includes error details TextBlock when error_details is non-empty."""
    renderer = TemplateRenderer()
    variables = {**_BASE_VARIABLES, "error_details": "SnowflakeError: timeout"}
    card = renderer.render(_TEMPLATE_PATH, variables)
    card_str = json.dumps(card)
    assert "Connector Error Details" in card_str
    assert "SnowflakeError: timeout" in card_str


@pytest.mark.unit
def test_template_schema_and_type() -> None:
    """Rendered card has correct AdaptiveCard schema and type fields."""
    renderer = TemplateRenderer()
    card = renderer.render(_TEMPLATE_PATH, _BASE_VARIABLES)
    assert card["type"] == "AdaptiveCard"
    assert "adaptivecards.io" in card["$schema"]


@pytest.mark.unit
def test_template_msteams_entities_contains_upn_mentions() -> None:
    """msteams.entities contains one mention entry per user with correct UPN."""
    renderer = TemplateRenderer()
    card = renderer.render(_TEMPLATE_PATH, _BASE_VARIABLES)
    entities = card["msteams"]["entities"]
    assert len(entities) == 2, f"Expected 2 mention entities, got {len(entities)}"
    upns = [e["mentioned"]["id"] for e in entities]
    assert "alice@douglas.de" in upns
    assert "bob@douglas.de" in upns


@pytest.mark.unit
def test_template_msteams_entities_empty_for_no_users() -> None:
    """msteams.entities renders as an empty array when notify_users is empty."""
    renderer = TemplateRenderer()
    variables = {**_BASE_VARIABLES, "notify_users": []}
    card = renderer.render(_TEMPLATE_PATH, variables)
    assert card["msteams"]["entities"] == []


@pytest.mark.unit
def test_template_has_open_url_action() -> None:
    """Rendered card includes an Action.OpenUrl pointing to the Prefect UI."""
    renderer = TemplateRenderer()
    card = renderer.render(_TEMPLATE_PATH, _BASE_VARIABLES)
    actions = card.get("actions", [])
    assert any(a.get("type") == "Action.OpenUrl" for a in actions), (
        "Expected at least one Action.OpenUrl in the card"
    )
    open_url_action = next(a for a in actions if a.get("type") == "Action.OpenUrl")
    assert "prefect" in open_url_action["url"]


@pytest.mark.unit
def test_template_factset_contains_connector_name() -> None:
    """FactSet in the card body shows the connector name."""
    renderer = TemplateRenderer()
    card = renderer.render(_TEMPLATE_PATH, _BASE_VARIABLES)
    card_str = json.dumps(card)
    assert "my_connector" in card_str


@pytest.mark.unit
def test_template_renders_with_special_characters_in_deployment_name() -> None:
    """Template handles special characters in deployment name without error."""
    renderer = TemplateRenderer()
    special_name = "connector/with-special_chars.prod"
    variables = {**_BASE_VARIABLES, "deployment_name": special_name}
    card = renderer.render(_TEMPLATE_PATH, variables)
    assert isinstance(card, dict)


@pytest.mark.unit
def test_template_failure_variant_uses_attention_style_and_color() -> None:
    """Failure variant renders with attention container style and Attention color."""
    renderer = TemplateRenderer()
    variables = {
        **_BASE_VARIABLES,
        "alert_title": "[DIF] Connector Flow Failed",
        "alert_style": "attention",
        "alert_color": "Attention",
    }
    card = renderer.render(_TEMPLATE_PATH, variables)
    card_str = json.dumps(card)
    assert "[DIF] Connector Flow Failed" in card_str
    assert "attention" in card_str
    assert "Attention" in card_str


@pytest.mark.unit
def test_template_crash_variant_uses_warning_style_and_color() -> None:
    """Crash variant renders with warning container style and Warning color."""
    renderer = TemplateRenderer()
    variables = {
        **_BASE_VARIABLES,
        "alert_title": "[DIF] Connector Flow Crashed",
        "alert_style": "warning",
        "alert_color": "Warning",
        "error_message": "Flow run 'my-run' crashed.",
    }
    card = renderer.render(_TEMPLATE_PATH, variables)
    card_str = json.dumps(card)
    assert "[DIF] Connector Flow Crashed" in card_str
    assert "warning" in card_str
    assert "Warning" in card_str
    assert "crashed" in card_str
