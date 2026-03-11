"""Unit tests for the teams_notifier TemplateRenderer."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from teams_notifier.exceptions import TemplateError
from teams_notifier.templates import TemplateRenderer

DATA_DIR = Path(__file__).parent.parent / "data"


@pytest.mark.unit
def test_render_substitution() -> None:
    renderer = TemplateRenderer()
    variables = {
        "status": "OK",
        "pipeline_name": "my_pipeline",
        "timestamp": "2026-03-11T12:00:00",
        "severity": "low",
    }

    result = renderer.render(DATA_DIR / "alert_template.json", variables)

    facts = result["body"][1]["facts"]
    status_fact = next(f for f in facts if f["title"] == "Status")
    assert status_fact["value"] == "OK"


@pytest.mark.unit
def test_render_conditionals_high_severity() -> None:
    renderer = TemplateRenderer()
    variables = {
        "status": "FAILED",
        "pipeline_name": "critical_pipeline",
        "timestamp": "2026-03-11T12:00:00",
        "severity": "high",
    }

    result = renderer.render(DATA_DIR / "alert_template.json", variables)

    assert result["body"][0]["color"] == "Attention"


@pytest.mark.unit
def test_render_conditionals_low_severity() -> None:
    renderer = TemplateRenderer()
    variables = {
        "status": "OK",
        "pipeline_name": "my_pipeline",
        "timestamp": "2026-03-11T12:00:00",
        "severity": "low",
    }

    result = renderer.render(DATA_DIR / "alert_template.json", variables)

    assert result["body"][0]["color"] == "Default"


@pytest.mark.unit
def test_render_defaults_filter() -> None:
    renderer = TemplateRenderer()
    # title is intentionally omitted — the template uses default('Alert')
    variables = {
        "status": "OK",
        "pipeline_name": "my_pipeline",
        "timestamp": "2026-03-11T12:00:00",
        "severity": "low",
    }

    result = renderer.render(DATA_DIR / "alert_template.json", variables)

    assert result["body"][0]["text"] == "Alert"


@pytest.mark.unit
def test_render_loops(tmp_path: Path) -> None:
    template_content = """{
  "type": "AdaptiveCard",
  "items": [{% for item in items %}
    {"type": "TextBlock", "text": "{{ item }}"}{% if not loop.last %},{% endif %}
  {% endfor %}]
}"""
    template_file = tmp_path / "loop_template.json"
    template_file.write_text(template_content, encoding="utf-8")
    renderer = TemplateRenderer()

    result = renderer.render(template_file, {"items": ["apple", "banana", "cherry"]})

    assert len(result["items"]) == 3
    assert result["items"][0]["text"] == "apple"
    assert result["items"][2]["text"] == "cherry"


@pytest.mark.unit
def test_render_missing_var_raises_template_error() -> None:
    renderer = TemplateRenderer()
    # Providing no variables; 'status', 'pipeline_name', etc. are required
    with pytest.raises(TemplateError, match="Template rendering failed"):
        renderer.render(DATA_DIR / "alert_template.json", {})


@pytest.mark.unit
def test_render_static_card_no_variables() -> None:
    renderer = TemplateRenderer()

    result = renderer.render(DATA_DIR / "issue_card.json", {})

    assert result["type"] == "AdaptiveCard"
    assert result["version"] == "1.5"


@pytest.mark.unit
def test_load_template_file_not_found_raises() -> None:
    renderer = TemplateRenderer()

    with pytest.raises(TemplateError, match="Template file not found"):
        renderer.render("/nonexistent/path/template.json")


@pytest.mark.unit
def test_render_produces_valid_json() -> None:
    renderer = TemplateRenderer()
    variables = {
        "status": "OK",
        "pipeline_name": "my_pipeline",
        "timestamp": "2026-03-11T12:00:00",
        "severity": "low",
    }

    result = renderer.render(DATA_DIR / "alert_template.json", variables)

    assert isinstance(result, dict)
    # Re-serialise and re-parse to confirm it's round-trip valid JSON
    assert json.loads(json.dumps(result)) == result


@pytest.mark.unit
def test_render_issue_card_unchanged() -> None:
    renderer = TemplateRenderer()
    expected = json.loads((DATA_DIR / "issue_card.json").read_text(encoding="utf-8"))

    result = renderer.render(DATA_DIR / "issue_card.json", {})

    assert result == expected


@pytest.mark.unit
def test_render_string_with_variables() -> None:
    renderer = TemplateRenderer()
    template_str = '{"type": "AdaptiveCard", "title": "{{ title }}"}'

    result = renderer.render_string(template_str, {"title": "Hello World"})

    assert result["title"] == "Hello World"


@pytest.mark.unit
def test_render_string_missing_var_raises() -> None:
    renderer = TemplateRenderer()
    template_str = '{"type": "AdaptiveCard", "title": "{{ missing_var }}"}'

    with pytest.raises(TemplateError, match="Template rendering failed"):
        renderer.render_string(template_str, {})
