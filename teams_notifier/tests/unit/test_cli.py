"""Unit tests for the teams_notifier CLI."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from teams_notifier.cli import main

DATA_DIR = Path(__file__).parent.parent / "data"
WEBHOOK_URL = "https://example.webhook.office.com/webhookb2/test-channel"
MOCK_RESPONSE = {"status_code": 200, "success": True, "retries": 0}

_MINIMAL_CARD = {"type": "AdaptiveCard", "version": "1.5", "body": []}


@pytest.mark.unit
def test_cli_send_with_webhook_url_and_card_file(tmp_path: Path) -> None:
    """Send command succeeds with --webhook-url and --card-file."""
    card_path = tmp_path / "card.json"
    card_path.write_text(json.dumps(_MINIMAL_CARD), encoding="utf-8")

    runner = CliRunner()
    with patch("teams_notifier.cli.send_card", return_value=MOCK_RESPONSE) as mock_send:
        result = runner.invoke(
            main,
            ["send", "--webhook-url", WEBHOOK_URL, "--card-file", str(card_path)],
        )

    assert result.exit_code == 0, result.output
    assert "Card sent successfully" in result.output
    assert "HTTP 200" in result.output
    mock_send.assert_called_once()
    call_kwargs = mock_send.call_args.kwargs
    assert call_kwargs["webhook_url"] == WEBHOOK_URL
    assert call_kwargs["card"] == _MINIMAL_CARD


@pytest.mark.unit
def test_cli_send_with_template_file(tmp_path: Path) -> None:
    """Send command passes --template-file and parsed --var correctly."""
    template_path = tmp_path / "tmpl.json"
    template_path.write_text(json.dumps(_MINIMAL_CARD), encoding="utf-8")

    runner = CliRunner()
    with patch("teams_notifier.cli.send_card", return_value=MOCK_RESPONSE) as mock_send:
        result = runner.invoke(
            main,
            [
                "send",
                "--webhook-url",
                WEBHOOK_URL,
                "--template-file",
                str(template_path),
                "--var",
                "status=OK",
            ],
        )

    assert result.exit_code == 0, result.output
    call_kwargs = mock_send.call_args.kwargs
    assert call_kwargs["template_path"] == str(template_path)
    assert call_kwargs["variables"] == {"status": "OK"}


@pytest.mark.unit
def test_cli_send_with_inline_vars(tmp_path: Path) -> None:
    """Multiple --var flags are all parsed into the variables dict."""
    card_path = tmp_path / "card.json"
    card_path.write_text(json.dumps(_MINIMAL_CARD), encoding="utf-8")

    runner = CliRunner()
    with patch("teams_notifier.cli.send_card", return_value=MOCK_RESPONSE) as mock_send:
        result = runner.invoke(
            main,
            [
                "send",
                "--webhook-url",
                WEBHOOK_URL,
                "--card-file",
                str(card_path),
                "--var",
                "env=prod",
                "--var",
                "version=1.2.3",
            ],
        )

    assert result.exit_code == 0, result.output
    call_kwargs = mock_send.call_args.kwargs
    assert call_kwargs["variables"] == {"env": "prod", "version": "1.2.3"}


@pytest.mark.unit
def test_cli_send_missing_channel_and_url_errors() -> None:
    """Send command exits with error when no channel or webhook URL is given."""
    from teams_notifier.exceptions import ConfigError

    runner = CliRunner()
    with patch("teams_notifier.cli.send_card", side_effect=ConfigError("No webhook")):
        result = runner.invoke(main, ["send"])

    assert result.exit_code != 0
    assert "Error" in result.output


@pytest.mark.unit
def test_cli_send_missing_template_and_card_errors() -> None:
    """Send command exits with error when TeamsNotifierError is raised."""
    from teams_notifier.exceptions import TemplateError

    runner = CliRunner()
    with patch(
        "teams_notifier.cli.send_card",
        side_effect=TemplateError("No template or card"),
    ):
        result = runner.invoke(
            main,
            ["send", "--webhook-url", WEBHOOK_URL],
        )

    assert result.exit_code != 0
    assert "Error" in result.output


@pytest.mark.unit
def test_cli_validate_config_valid() -> None:
    """Validate command reports success for a valid config file."""
    runner = CliRunner()
    result = runner.invoke(
        main,
        ["validate", "-c", str(DATA_DIR / "sample_config.yaml")],
    )

    assert result.exit_code == 0, result.output
    assert "Config is valid" in result.output
    assert "2 channel(s)" in result.output
    assert "2 template(s)" in result.output


@pytest.mark.unit
def test_cli_validate_config_invalid(tmp_path: Path) -> None:
    """Validate command exits with error for an invalid config file."""
    bad_config = tmp_path / "bad.yaml"
    bad_config.write_text(
        "channels:\n  bad_channel:\n    webhook_url: not-a-url\n",
        encoding="utf-8",
    )

    runner = CliRunner()
    result = runner.invoke(main, ["validate", "-c", str(bad_config)])

    assert result.exit_code != 0
    assert "Config validation failed" in result.output


@pytest.mark.unit
def test_cli_list_channels() -> None:
    """list-channels command prints all channel names from the config."""
    runner = CliRunner()
    result = runner.invoke(
        main,
        ["list-channels", "-c", str(DATA_DIR / "sample_config.yaml")],
    )

    assert result.exit_code == 0, result.output
    assert "alerts" in result.output
    assert "info" in result.output


@pytest.mark.unit
def test_cli_list_templates() -> None:
    """list-templates command prints all template names from the config."""
    runner = CliRunner()
    result = runner.invoke(
        main,
        ["list-templates", "-c", str(DATA_DIR / "sample_config.yaml")],
    )

    assert result.exit_code == 0, result.output
    assert "alert_high" in result.output
    assert "info_simple" in result.output


@pytest.mark.unit
def test_cli_send_var_invalid_format_exits() -> None:
    """--var flag with no '=' exits with error message."""
    runner = CliRunner()
    result = runner.invoke(
        main,
        ["send", "--webhook-url", WEBHOOK_URL, "--var", "invalidformat"],
    )

    assert result.exit_code != 0
    assert "Invalid variable format" in result.output
