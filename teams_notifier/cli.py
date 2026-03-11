"""CLI entry point for teams_notifier."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import click

from teams_notifier import send_card
from teams_notifier.config import load_config
from teams_notifier.exceptions import TeamsNotifierError


@click.group()
def main() -> None:
    """Send Adaptive Cards to Microsoft Teams via Incoming Webhooks."""


@main.command()
@click.option(
    "--config",
    "-c",
    "config_path",
    type=click.Path(exists=True),
    help="Path to config YAML file.",
)
@click.option("--channel", help="Named channel from config.")
@click.option(
    "--webhook-url",
    "webhook_url",
    help="Direct webhook URL (alternative to --channel).",
)
@click.option("--template", "-t", help="Named template from config.")
@click.option(
    "--template-file",
    "template_file",
    type=click.Path(exists=True),
    help="Direct path to template JSON file.",
)
@click.option(
    "--card-file",
    "card_file",
    type=click.Path(exists=True),
    help="Pre-rendered card JSON file.",
)
@click.option(
    "--var",
    "-v",
    multiple=True,
    help="Template variable as key=value (repeatable).",
)
def send(  # noqa: PLR0913
    config_path: str | None,
    channel: str | None,
    webhook_url: str | None,
    template: str | None,
    template_file: str | None,
    card_file: str | None,
    var: tuple[str, ...],
) -> None:
    """Send an Adaptive Card to a Teams channel."""
    variables = _parse_vars(var)
    card_dict = _load_card_file(card_file)

    try:
        result = send_card(
            config_path=config_path,
            channel=channel,
            webhook_url=webhook_url,
            template=template,
            template_path=template_file,
            card=card_dict,
            variables=variables if variables else None,
        )
    except TeamsNotifierError as exc:
        click.echo(f"Error: {exc}", err=True)
        sys.exit(1)

    status = result["status_code"]
    retries = result["retries"]
    click.echo(f"Card sent successfully (HTTP {status}, retries: {retries})")


@main.command()
@click.option(
    "--config",
    "-c",
    "config_path",
    type=click.Path(exists=True),
    required=True,
    help="Path to config YAML file.",
)
def validate(config_path: str) -> None:
    """Validate a config file without sending any cards."""
    try:
        cfg = load_config(config_path)
    except TeamsNotifierError as exc:
        click.echo(f"Config validation failed: {exc}", err=True)
        sys.exit(1)

    channel_count = len(cfg.channels)
    template_count = len(cfg.templates)
    click.echo(
        f"Config is valid: {channel_count} channel(s), {template_count} template(s)",
    )


@main.command("list-channels")
@click.option(
    "--config",
    "-c",
    "config_path",
    type=click.Path(exists=True),
    required=True,
    help="Path to config YAML file.",
)
def list_channels(config_path: str) -> None:
    """List available channels from the config file."""
    try:
        cfg = load_config(config_path)
    except TeamsNotifierError as exc:
        click.echo(f"Error loading config: {exc}", err=True)
        sys.exit(1)

    if not cfg.channels:
        click.echo("No channels defined.")
        return

    for name, channel in sorted(cfg.channels.items()):
        desc = f" — {channel.description}" if channel.description else ""
        click.echo(f"  {name}{desc}")


@main.command("list-templates")
@click.option(
    "--config",
    "-c",
    "config_path",
    type=click.Path(exists=True),
    required=True,
    help="Path to config YAML file.",
)
def list_templates(config_path: str) -> None:
    """List available templates from the config file."""
    try:
        cfg = load_config(config_path)
    except TeamsNotifierError as exc:
        click.echo(f"Error loading config: {exc}", err=True)
        sys.exit(1)

    if not cfg.templates:
        click.echo("No templates defined.")
        return

    for name, tmpl in sorted(cfg.templates.items()):
        desc = f" — {tmpl.description}" if tmpl.description else ""
        click.echo(f"  {name}: {tmpl.path}{desc}")


def _parse_vars(var_args: tuple[str, ...]) -> dict[str, str]:
    """Parse key=value variable arguments into a dict.

    Args:
        var_args: Tuple of "key=value" strings from Click's --var option.

    Returns:
        Dict of parsed key-value pairs.

    """
    result: dict[str, str] = {}
    for item in var_args:
        if "=" not in item:
            click.echo(
                f"Invalid variable format '{item}', expected key=value",
                err=True,
            )
            sys.exit(1)
        key, _, value = item.partition("=")
        result[key.strip()] = value
    return result


def _load_card_file(card_file: str | None) -> dict[str, Any] | None:
    """Load a card from a JSON file if specified.

    Args:
        card_file: Path to JSON file or None.

    Returns:
        Parsed card dict or None.

    """
    if card_file is None:
        return None
    path = Path(card_file)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        click.echo(f"Error reading card file '{card_file}': {exc}", err=True)
        sys.exit(1)
