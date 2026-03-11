"""Unit tests for teams_notifier YAML config loading and Pydantic validation."""

from __future__ import annotations

from pathlib import Path

import pytest

from teams_notifier.config import NotifierConfig, load_config
from teams_notifier.exceptions import ConfigError

SAMPLE_CONFIG_PATH: Path = Path(__file__).parent.parent / "data" / "sample_config.yaml"


@pytest.mark.unit
def test_load_config_from_yaml() -> None:
    config = load_config(SAMPLE_CONFIG_PATH)

    assert isinstance(config, NotifierConfig)
    assert len(config.channels) == 2
    assert len(config.templates) == 2


@pytest.mark.unit
def test_load_config_expands_env_vars(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(
        "MY_WEBHOOK_URL",
        "https://example.webhook.office.com/webhookb2/dynamic",
    )
    yaml_content = (
        "channels:\n"
        "  dynamic:\n"
        '    webhook_url: "${MY_WEBHOOK_URL}"\n'
        '    description: "Dynamic channel"\n'
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    config = load_config(config_file)

    assert "dynamic" in config.channels
    assert "dynamic" in str(config.channels["dynamic"].webhook_url)


@pytest.mark.unit
def test_load_config_missing_file_raises_config_error(tmp_path) -> None:
    missing = tmp_path / "nonexistent.yaml"

    with pytest.raises(ConfigError, match="Config file not found"):
        load_config(missing)


@pytest.mark.unit
def test_load_config_invalid_yaml_raises_config_error(tmp_path) -> None:
    config_file = tmp_path / "bad.yaml"
    config_file.write_text("channels: [\nunterminated")

    with pytest.raises(ConfigError, match="Invalid YAML"):
        load_config(config_file)


@pytest.mark.unit
def test_channel_config_requires_webhook_url(tmp_path) -> None:
    yaml_content = "channels:\n  no_url:\n    description: 'Missing webhook_url'\n"
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    with pytest.raises(ConfigError, match="Config validation failed"):
        load_config(config_file)


@pytest.mark.unit
def test_channel_config_validates_webhook_url_format(tmp_path) -> None:
    yaml_content = "channels:\n  bad:\n    webhook_url: 'not-a-url'\n"
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    with pytest.raises(ConfigError, match="Config validation failed"):
        load_config(config_file)


@pytest.mark.unit
def test_channel_config_accepts_valid_webhook_url(tmp_path) -> None:
    yaml_content = (
        "channels:\n"
        "  teams:\n"
        "    webhook_url: 'https://example.webhook.office.com/webhookb2/valid-channel'\n"
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    config = load_config(config_file)

    assert "teams" in config.channels


@pytest.mark.unit
def test_template_config_requires_path(tmp_path) -> None:
    yaml_content = (
        "channels:\n"
        "  ch:\n"
        "    webhook_url: 'https://example.webhook.office.com/webhookb2/ch'\n"
        "templates:\n"
        "  no_path:\n"
        "    description: 'Missing path field'\n"
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    with pytest.raises(ConfigError, match="Config validation failed"):
        load_config(config_file)


@pytest.mark.unit
def test_default_values_applied(tmp_path) -> None:
    yaml_content = (
        "channels:\n"
        "  ch:\n"
        "    webhook_url: 'https://example.webhook.office.com/webhookb2/ch'\n"
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    config = load_config(config_file)

    assert config.defaults.timeout_seconds == 30
    assert config.defaults.max_retries == 3
    assert config.defaults.retry_backoff_factor == 2.0


@pytest.mark.unit
def test_load_config_channels_accessible() -> None:
    config = load_config(SAMPLE_CONFIG_PATH)

    assert "alerts" in config.channels
    assert "info" in config.channels
    assert config.channels["alerts"].description == "Critical alerts channel"


@pytest.mark.unit
def test_load_config_templates_accessible() -> None:
    config = load_config(SAMPLE_CONFIG_PATH)

    assert "alert_high" in config.templates
    assert "info_simple" in config.templates
    assert config.templates["alert_high"].path == "./templates/alert_high.json"


@pytest.mark.unit
def test_minimal_config_no_templates_no_defaults(tmp_path) -> None:
    yaml_content = (
        "channels:\n"
        "  only:\n"
        "    webhook_url: 'https://example.webhook.office.com/webhookb2/only'\n"
    )
    config_file = tmp_path / "config.yaml"
    config_file.write_text(yaml_content)

    config = load_config(config_file)

    assert config.templates == {}
    assert config.defaults.timeout_seconds == 30
