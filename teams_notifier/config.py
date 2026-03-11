"""YAML config loading and Pydantic validation for the teams_notifier package.

Provides :class:`NotifierConfig` and related sub-models that describe the
structure of a ``teams_notifier`` YAML configuration file, along with the
:func:`load_config` function that reads, expands environment variables in,
and validates that file.
"""

from __future__ import annotations

import os
from pathlib import Path

import yaml
from pydantic import BaseModel, HttpUrl, ValidationError

from teams_notifier.exceptions import ConfigError


class ChannelConfig(BaseModel):
    """Configuration for a named Teams channel webhook.

    Attributes:
        webhook_url: Fully-qualified HTTPS URL for the Teams incoming webhook.
        description: Optional human-readable label for the channel.

    """

    webhook_url: HttpUrl
    description: str = ""


class TemplateConfig(BaseModel):
    """Configuration for a named Adaptive Card template.

    Attributes:
        path: File-system path (absolute or relative) to the JSON template.
        description: Optional human-readable label for the template.

    """

    path: str
    description: str = ""


class DefaultsConfig(BaseModel):
    """Global defaults applied to every outbound webhook request.

    Attributes:
        timeout_seconds: Maximum seconds to wait for a webhook response.
        max_retries: Number of retry attempts on transient failures.
        retry_backoff_factor: Multiplicative factor between retry delays.

    """

    timeout_seconds: int = 30
    max_retries: int = 3
    retry_backoff_factor: float = 2.0


class NotifierConfig(BaseModel):
    """Root configuration model for the teams_notifier package.

    Attributes:
        channels: Mapping of channel name to its :class:`ChannelConfig`.
        templates: Mapping of template name to its :class:`TemplateConfig`.
        defaults: Global request defaults; falls back to :class:`DefaultsConfig`
            built-in values when omitted from the YAML file.

    """

    channels: dict[str, ChannelConfig]
    templates: dict[str, TemplateConfig] = {}
    defaults: DefaultsConfig = DefaultsConfig()


def load_config(path: str | Path) -> NotifierConfig:
    """Load and validate the Teams Notifier configuration from a YAML file.

    Reads the file at *path*, expands ``${VAR}`` and ``$VAR`` environment
    variable references in the raw text, parses the result as YAML, and
    validates the data with :class:`NotifierConfig`.

    Args:
        path: Path to the YAML configuration file.

    Returns:
        A validated :class:`NotifierConfig` instance populated with the
        values from the file.

    Raises:
        ConfigError: If the file cannot be found, the YAML is malformed, or
            the contents fail Pydantic validation.

    """
    config_path = Path(path)

    try:
        raw_content = config_path.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        msg = f"Config file not found: {config_path}"
        raise ConfigError(msg) from exc

    expanded = os.path.expandvars(raw_content)

    try:
        data = yaml.safe_load(expanded)
    except yaml.YAMLError as exc:
        msg = f"Invalid YAML in config file {config_path}: {exc}"
        raise ConfigError(msg) from exc

    try:
        return NotifierConfig.model_validate(data)
    except ValidationError as exc:
        msg = f"Config validation failed: {exc}"
        raise ConfigError(msg) from exc
