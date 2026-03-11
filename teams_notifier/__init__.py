"""Teams Notifier — Send Adaptive Cards to Microsoft Teams via Incoming Webhooks."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from pathlib import Path

try:
    __version__ = version("teams-notifier")
except PackageNotFoundError:
    __version__ = "0.0.0.dev0"

from teams_notifier.client import TeamsWebhookClient
from teams_notifier.config import NotifierConfig, load_config
from teams_notifier.exceptions import (
    ConfigError,
    TeamsNotifierError,
    TemplateError,
    WebhookError,
    WebhookHTTPError,
)
from teams_notifier.models import TeamsPayload
from teams_notifier.templates import TemplateRenderer

__all__ = [
    "ConfigError",
    "NotifierConfig",
    "TeamsNotifierError",
    "TemplateError",
    "WebhookError",
    "WebhookHTTPError",
    "__version__",
    "load_config",
    "send_card",
]


def send_card(  # noqa: PLR0913 — public API requires many optional parameters
    *,
    config: NotifierConfig | None = None,
    config_path: str | Path | None = None,
    channel: str | None = None,
    webhook_url: str | None = None,
    template: str | None = None,
    template_path: str | Path | None = None,
    card: dict[str, Any] | None = None,
    variables: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Send an Adaptive Card to a Microsoft Teams channel via Incoming Webhook.

    Supports two usage patterns:

    - **Config-based**: provide ``config`` or ``config_path`` with named
      ``channel`` and/or ``template``.
    - **Direct**: provide ``webhook_url`` and ``template_path`` or ``card``
      directly (Prefect connector pattern).

    At least one of ``channel`` or ``webhook_url`` must be provided.
    At least one of ``template``, ``template_path``, or ``card`` must be provided.

    Args:
        config: Pre-loaded NotifierConfig. Ignored if ``config_path`` is given.
        config_path: Path to YAML config file. Loaded if ``config`` is not provided.
        channel: Named channel from config to resolve the webhook URL.
        webhook_url: Direct webhook URL (alternative to ``channel``).
        template: Named template from config to resolve the template path.
        template_path: Direct path to a Jinja2 template JSON file.
        card: Pre-built Adaptive Card dict to send directly (skips template rendering).
        variables: Template variables for Jinja2 rendering.

    Returns:
        Response dict with keys: ``status_code`` (int), ``success`` (bool),
        ``retries`` (int).

    Raises:
        ConfigError: If channel/template name is unknown, config is invalid, or
            neither ``channel`` nor ``webhook_url`` is provided.
        TemplateError: If template rendering fails.
        WebhookHTTPError: If the webhook returns a non-2xx response after retries.
        WebhookError: If a network-level error occurs.

    """
    resolved_url = _resolve_webhook_url(config, config_path, channel, webhook_url)
    card_dict = _resolve_card(
        config,
        config_path,
        template,
        template_path,
        card,
        variables,
    )

    payload = TeamsPayload.from_card(card_dict)
    payload_dict = payload.to_dict()

    cfg = _maybe_load_config(config, config_path)
    if cfg is not None:
        client = TeamsWebhookClient(
            timeout=cfg.defaults.timeout_seconds,
            max_retries=cfg.defaults.max_retries,
            backoff_factor=cfg.defaults.retry_backoff_factor,
        )
    else:
        client = TeamsWebhookClient()

    return client.send(str(resolved_url), payload_dict)


def _maybe_load_config(
    config: NotifierConfig | None,
    config_path: str | Path | None,
) -> NotifierConfig | None:
    """Load config from path if not already provided.

    Args:
        config: An already-loaded NotifierConfig, or None.
        config_path: A file-system path to a YAML config, or None.

    Returns:
        The provided config, the loaded config from path, or None if neither
        was given.

    """
    if config is not None:
        return config
    if config_path is not None:
        return load_config(config_path)
    return None


def _resolve_webhook_url(
    config: NotifierConfig | None,
    config_path: str | Path | None,
    channel: str | None,
    webhook_url: str | None,
) -> str:
    """Resolve the webhook URL from a channel name or a direct URL.

    Args:
        config: An already-loaded NotifierConfig, or None.
        config_path: A file-system path to a YAML config, or None.
        channel: Named channel key from config, or None.
        webhook_url: A direct webhook URL string, or None.

    Returns:
        The resolved webhook URL string.

    Raises:
        ConfigError: If the channel name is unknown, no config is available when
            one is required, or neither ``channel`` nor ``webhook_url`` is given.

    """
    if webhook_url is not None:
        return webhook_url
    if channel is not None:
        cfg = _maybe_load_config(config, config_path)
        if cfg is None:
            msg = "A config or config_path is required when using channel name"
            raise ConfigError(msg)
        if channel not in cfg.channels:
            msg = f"Unknown channel '{channel}'. Available: {sorted(cfg.channels)}"
            raise ConfigError(msg)
        return str(cfg.channels[channel].webhook_url)
    msg = "Either 'channel' or 'webhook_url' must be provided"
    raise ConfigError(msg)


def _resolve_card(  # noqa: PLR0913 — mirrors send_card signature; all args are required
    config: NotifierConfig | None,
    config_path: str | Path | None,
    template: str | None,
    template_path: str | Path | None,
    card: dict[str, Any] | None,
    variables: dict[str, Any] | None,
) -> dict[str, Any]:
    """Resolve the Adaptive Card dict from a template name, path, or direct dict.

    Args:
        config: An already-loaded NotifierConfig, or None.
        config_path: A file-system path to a YAML config, or None.
        template: Named template key from config, or None.
        template_path: Direct file-system path to a Jinja2 template, or None.
        card: A pre-built Adaptive Card dict, or None.
        variables: Jinja2 template variables for rendering, or None.

    Returns:
        A parsed Adaptive Card dict ready to be wrapped in a Teams payload.

    Raises:
        ConfigError: If the template name is unknown, no config is available when
            one is required, or no card source is provided.
        TemplateError: If template rendering or JSON parsing fails.

    """
    if card is not None:
        return card

    renderer = TemplateRenderer()

    if template_path is not None:
        return renderer.render(template_path, variables)

    if template is not None:
        cfg = _maybe_load_config(config, config_path)
        if cfg is None:
            msg = "A config or config_path is required when using template name"
            raise ConfigError(msg)
        if template not in cfg.templates:
            msg = f"Unknown template '{template}'. Available: {sorted(cfg.templates)}"
            raise ConfigError(msg)
        resolved_path = cfg.templates[template].path
        return renderer.render(resolved_path, variables)

    msg = "One of 'template', 'template_path', or 'card' must be provided"
    raise ConfigError(msg)
