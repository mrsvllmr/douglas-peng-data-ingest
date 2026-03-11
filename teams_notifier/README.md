# Teams Notifier

Send parameterized [Adaptive Cards](https://adaptivecards.io/) to Microsoft Teams channels via Incoming Webhooks.

## Overview

`teams_notifier` is a self-contained Python package that sends Adaptive Cards to Microsoft Teams via Incoming Webhooks. It exposes:
- A **Python API** (`from teams_notifier import send_card`) for programmatic use
- A **CLI** (`teams-notify`) for bash scripts, CI pipelines, and cronjobs
- **Jinja2** template engine for parameterized cards

Primary use case: **alarm notifications from Prefect connector flows** when something breaks. Webhook URLs and template paths can be passed as deployment parameters in `prefect.yaml`.

**Note:** Microsoft is migrating Teams Incoming Webhooks to Power Automate Workflows. This library works with both, as both accept the same POST + JSON payload format.

## Installation

### From Azure Artifacts (recommended for other repositories)

The `teams-notifier` package is published to the Douglas Azure Artifacts Python feed as part of the CI/CD pipeline. Every merge to `main` publishes a beta version (with prerelease tag), and every stable release publishes a final version.

**Using uv (recommended):**
```bash
uv add teams-notifier --extra-index-url https://pkgs.dev.azure.com/dglecom/DataHub/_packaging/PENG-teams-notifier/pypi/simple/
```

**Using pip:**
```bash
pip install teams-notifier --extra-index-url https://pkgs.dev.azure.com/dglecom/DataHub/_packaging/PENG-teams-notifier/pypi/simple/
```

**Using pyproject.toml:**
```toml
[[tool.uv.index]]
name = "douglas-artifacts"
url = "https://pkgs.dev.azure.com/dglecom/DataHub/_packaging/PENG-teams-notifier/pypi/simple/"

[project]
dependencies = [
    "teams-notifier",
]
```

Replace `{org}`, `{project}`, and `{feed}` with the actual Azure DevOps organization, project, and feed name (recommended: `peng-python-packages`).

### Within this repository

```bash
uv sync --group teams_notifier
```

## Publishing & Package Info

**Package:** `teams-notifier` | **License:** MIT | **Python:** `~=3.11.1`

This package is published to **Azure Artifacts** by the CI/CD pipeline:
- **CI** (on merge to `main`): Publishes beta version (e.g., `2.0.0b5`) when `teams_notifier/` changes
- **CD** (on release): Publishes stable version (e.g., `2.0.0`)
- **Version tracking:** Derived automatically from Git tags managed by Commitizen — always in sync with the monorepo version
- **CLI:** `teams-notify` command available after installation for scripts and CI pipelines

## Quick Start

### Python API

```python
from teams_notifier import send_card

# Simple: direct webhook URL + card dict
send_card(
    webhook_url="https://company.webhook.office.com/...",
    card={"$schema": "...", "type": "AdaptiveCard", "version": "1.5", "body": [...]},
)

# With Jinja2 template
send_card(
    webhook_url="https://company.webhook.office.com/...",
    template_path="./templates/alert_high.json",
    variables={
        "title": "Pipeline Failed",
        "status": "FAILED",
        "connector_name": "meta_store_sales",
        "timestamp": "2026-03-11T10:00:00",
        "error": "Connection timeout",
        "severity": "high",
    },
)

# Config-based with named channels and templates
from teams_notifier import load_config
send_card(
    config_path="./teams_notifier.yaml",
    channel="alerts",
    template="alert_high",
    variables={"title": "ETL Failed", "status": "FAILED", "timestamp": "2026-03-11T10:00:00"},
)
```

### CLI

```bash
# Send using direct webhook URL and template file
teams-notify send --webhook-url "$WEBHOOK_URL" --template-file ./alert_high.json \
  --var title="ETL Failed" --var status=FAILED --var timestamp="2026-03-11T10:00:00"

# Send using config file with named channel and template
teams-notify send -c config.yaml --channel alerts --template alert_high \
  --var title="ETL Failed" --var status=FAILED

# Validate config without sending
teams-notify validate -c config.yaml

# List available channels and templates
teams-notify list-channels -c config.yaml
teams-notify list-templates -c config.yaml
```

## Connector Integration (Prefect)

The primary use case is sending alarms from Prefect connector flows when errors occur.

### 1. Add fields to your connector's config model (`config.py`)

```python
from pydantic_settings import BaseSettings

class MetaStoreConfig(BaseSettings):
    # ... existing fields ...
    teams_webhook_url: str | None = None
    teams_alert_template: str | None = None
```

### 2. Add deployment parameters in `prefect.yaml`

```yaml
deployments:
  - name: meta_store_sales_de_prod
    # ... existing config ...
    parameters:
      config:
        country: "DE"
        teams_webhook_url: "${TEAMS_ALERTS_WEBHOOK_URL}"
        teams_alert_template: "prefect/connectors/meta_store_sales/templates/alert.json"
        # ... rest of config ...
```

### 3. Call `send_card()` in the flow's error handler (`main.py`)

```python
from datetime import datetime
from teams_notifier import send_card

@flow
def send_store_sales_to_meta(config: MetaStoreConfig) -> None:
    try:
        # ... existing flow logic ...
    except Exception as exc:
        if config.teams_webhook_url and config.teams_alert_template:
            send_card(
                webhook_url=config.teams_webhook_url,
                template_path=config.teams_alert_template,
                variables={
                    "connector_name": "meta_store_sales",
                    "country": config.country,
                    "error": str(exc),
                    "timestamp": datetime.now().isoformat(),
                    "severity": "high",
                    "status": "FAILED",
                    "title": "meta_store_sales connector failed",
                },
            )
        raise  # Always re-raise — don't swallow the original error
```

**Important:** Always `raise` after sending the notification. Never swallow the original exception.

## Configuration

### YAML Config Format

```yaml
channels:
  alerts:
    webhook_url: "https://company.webhook.office.com/..."  # or ${ENV_VAR}
    description: "Critical alerts channel"

templates:
  alert_high:
    path: "./templates/alert_high.json"
    description: "High-severity alert card"

defaults:
  timeout_seconds: 30
  max_retries: 3
  retry_backoff_factor: 2.0
```

Environment variables in `${VAR}` syntax are expanded automatically before parsing.

**Security:** Never commit webhook URLs to version control. Use environment variables or Prefect deployment parameters.

## Template Authoring

Templates are Jinja2 files that render to Adaptive Card JSON.

### Supported syntax

```json
{
  "$schema": "https://adaptivecards.io/schemas/adaptive-card.json",
  "type": "AdaptiveCard",
  "version": "1.5",
  "body": [
    {
      "type": "TextBlock",
      "text": "{{ title | default('Alert') }}",
      "color": "{% if severity == 'high' %}Attention{% else %}Default{% endif %}"
    }
  ]
}
```

### Supported Jinja2 features
- Variables: `{{ status }}`
- Filters: `{{ value | default('N/A') }}`, `{{ name | upper }}`
- Conditionals: `{% if condition %}...{% endif %}`
- Loops: `{% for item in items %}...{% endfor %}`

### Security
- Templates use `SandboxedEnvironment` with `StrictUndefined`
- Missing variables raise `TemplateError` (rather than silently using empty string)
- Templates are trusted files; variables may come from external input

### Adaptive Cards Designer
Use the [Adaptive Cards Designer](https://adaptivecards.io/designer/) to build and preview cards.
Supported card version: **1.5**.

## Rate Limits & Retry

Teams Incoming Webhooks have the following rate limits:
- 4 requests/second
- 60 requests/30 seconds
- 100 requests/hour
- 1,800 requests/day

The library automatically retries on HTTP 429 (rate limit) and 5xx (server errors) with exponential backoff:
- Default: `max_retries=3`, `backoff_factor=2.0`
- Backoff sequence: 1s → 2s → 4s

## Error Handling

```python
from teams_notifier import send_card
from teams_notifier.exceptions import ConfigError, TemplateError, WebhookError, WebhookHTTPError

try:
    send_card(...)
except ConfigError as exc:
    # Invalid config or unknown channel/template
    ...
except TemplateError as exc:
    # Template file not found or rendering failed
    ...
except WebhookHTTPError as exc:
    # HTTP error from Teams (after retries exhausted)
    print(f"HTTP {exc.status_code}: {exc}")
except WebhookError as exc:
    # Network-level error (timeout, connection refused)
    ...
```

## Example Templates

See `examples/` directory:
- `alert_high.json` — High-severity alert with conditional severity coloring
- `info_simple.json` — Simple informational card
- `issue_card.json` — Issue tracker card with table layout (based on Teams sample)
- `config.yaml` — Reference configuration
