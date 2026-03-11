# **:material-microsoft-teams: Microsoft Teams** Notifier

Send parameterized [Adaptive Cards](https://adaptivecards.io/) to **:material-microsoft-teams: Microsoft Teams** channels via Incoming Webhooks — from **:simple-prefect: Prefect** connector flows, scripts, or CI pipelines.

## Overview

`teams_notifier` is a self-contained **:simple-python: Python** package (no **:simple-prefect: Prefect** dependency) that sends Adaptive Cards to **:material-microsoft-teams: Microsoft Teams**. It is primarily used to deliver **alarm notifications from :simple-prefect: Prefect connector flows** when errors occur, but it can also be invoked from any **:simple-python: Python** code, bash scripts, or CI pipelines.

**Key features:**

- **:simple-python: Python API** — `from teams_notifier import send_card` with two usage patterns
- **CLI** — `teams-notify` for scripts and CI pipelines
- **:simple-jinja: Jinja templates** — parameterized Adaptive CaN files
- **Retry logic** — exponential backoff on transient failures and rate limits
- **Config file** — named channels and templates for reusable setups

## Publishing & Availability

### Package Details

| Property | Value |
|----------|-------|
| **Package Name** | `teams-notifier` |
| **Latest Source** | [teams_notifier/](../../teams_notifier/) |
| **License** | MIT |
| **Python Requirement** | `~=3.11.1` |
| **Build System** | setuptools + setuptools-scm |
| **Versioning** | Independent via `teams-notifier-v*` git tags (Commitizen) |
| **Changelog** | [`teams_notifier/CHANGELOG.md`](../../teams_notifier/CHANGELOG.md) |

### Distribution

- **Published to:** **:simple-python: Azure Artifacts** (recommended feed name: `peng-python-packages`)
- **CI Pipeline:** [`teams-notifier-ci.yml`](https://dev.azure.com/dglecom/DataHub/_build) — triggers automatically on merge to `main` when `teams_notifier/` changes, publishes a **beta** version (e.g., `0.1.0b1`)
- **CD Pipeline:** [`teams-notifier-cd.yml`](https://dev.azure.com/dglecom/DataHub/_build) — triggered **manually** for **stable** releases (e.g., `0.1.0`)
- **Version Source:** Independent **:simple-git: Git tags** with prefix `teams-notifier-v*`, managed by **:simple-git: Commitizen** — version is decoupled from the monorepo/connector release cadence
- **Build Artifact:** Wheel + source tarball
- **CLI Entry Point:** `teams-notify` command available after install

!!! info "Dedicated CI/CD pipelines"
    `teams-notifier` has its own dedicated pipelines in `.azure-pipelines/` that are separate from the connector CI/CD. See `teams-notifier-pr.yml`, `teams-notifier-ci.yml`, and `teams-notifier-cd.yml`. PR checks run automatically when `teams_notifier/` files are modified.

!!! note "Incoming Webhooks → Power Automate Migration"
    **:material-microsoft-teams: Microsoft Teams** is migrating Incoming Webhooks to Power Automate Workflows. `teams_notifier` works with **both**, as they accept the same POST + JSON payload format.

## CI/CD Pipelines

`teams_notifier` has its own independent Azure pipelines:

- **[teams-notifier-pr.yml](../../.azure-pipelines/teams-notifier-pr.yml)** — runs PR checks (linting, tests, commit message validation) when `teams_notifier/` files change
- **[teams-notifier-ci.yml](../../.azure-pipelines/teams-notifier-ci.yml)** — automatically publishes **beta** releases to Azure Artifacts when changes merge to `main`
- **[teams-notifier-cd.yml](../../.azure-pipelines/teams-notifier-cd.yml)** — manually triggered for **stable** releases to Azure Artifacts

Like other framework pipelines, versioning is **Commitizen**-managed using independent `teams-notifier-v*` git tags, decoupled from the connector release cycle.

## Installation

The `teams-notifier` package is published to the Douglas Azure Artifacts :simple-python: Python feed as part of the CI/CD pipeline. Every merge to `main` publishes a beta version (with prerelease tag), and every stable release publishes a final version.

Douglas does not allow PAT-based authentication for Azure Artifacts. Instead, use the **Azure CLI** to authenticate:

1. **Get a fresh Entra ID token:**
   ```bash
   export ADO_TOKEN=$(az account get-access-token --resource 499b84ac-1321-427f-aa17-267ca6975798 --query "accessToken" --output tsv)
   ```

2. **Configure uv to use the token:**
   ```bash
   export UV_INDEX_DOUGLAS_ADO_USERNAME="vsts"
   export UV_INDEX_DOUGLAS_ADO_PASSWORD="${ADO_TOKEN}"
   ```

3. **Install the package:**
   ```bash
   uv sync
   ```
   or
   ```bash
   uv add teams-notifier
   ```

!!! note "Token expiration"
    Azure CLI tokens expire after 1 hour. Re-run step 1 to refresh if you encounter authentication errors during a long-running installation.

!!! tip "Automating token refresh"
    Add the export commands to your shell configuration (`.bashrc`, `.zshrc`, etc.) to automatically refresh tokens at shell startup.

## :simple-python: **Python** API

### `send_card()`

```python
from teams_notifier import send_card

send_card(
    *,
    config: NotifierConfig | None = None,
    config_path: str | Path | None = None,
    channel: str | None = None,
    webhook_url: str | None = None,
    template: str | None = None,
    template_path: str | Path | None = None,
    card: dict[str, Any] | None = None,
    variables: dict[str, Any] | None = None,
) -> dict[str, Any]
```

| Parameter | Type | Description |
|-----------|------|-------------|
| `config` | `NotifierConfig | None` | Pre-loaded config object. Ignored if `config_path` is given. |
| `config_path` | `str | Path | None` | Path to YAML config file. |
| `channel` | `str | None` | Named channel from config to resolve the webhook URL. |
| `webhook_url` | `str | None` | Direct webhook URL (alternative to `channel`). |
| `template` | `str | None` | Named template from config to resolve the template path. |
| `template_path` | `str | Path | None` | Direct path to a **:simple-jinja: Jinja** template JSON file. |
| `card` | `dict | None` | Pre-built Adaptive Card dict (skips template rendering). |
| `variables` | `dict | None` | Template variables for **:simple-jinja: Jinja** rendering. |

**Returns:** `dict` with keys `status_code` (int), `success` (bool), `retries` (int).

Supports two usage patterns:

=== "Config-based"
    Use named channels and templates defined in a YAML config file:

    ```python
    from teams_notifier import send_card

    send_card(
        config_path="./teams_notifier.yaml",
        channel="alerts",
        template="alert_high",
        variables={
            "title": "ETL Failed",
            "status": "FAILED",
            "timestamp": "2026-03-11T10:00:00",
        },
    )
    ```

=== "Direct (**:simple-prefect: Prefect** connector pattern)"
    Pass `webhook_url` and `template_path` directly — the preferred pattern for **:simple-prefect: Prefect** connector flows:

    ```python
    from teams_notifier import send_card

    send_card(
        webhook_url="https://company.webhook.office.com/...",
        template_path="./templates/alert.json",
        variables={
            "connector_name": "meta_store_sales",
            "error": "Connection timeout",
            "severity": "high",
            "status": "FAILED",
            "timestamp": "2026-03-11T10:00:00",
            "title": "meta_store_sales connector failed",
        },
    )
    ```

### Error Handling

All exceptions from this package are subclasses of `TeamsNotifierError`:

```python
TeamsNotifierError          ← catch-all for any package error
├── ConfigError             ← invalid config, unknown channel/template name
├── TemplateError           ← **:simple-jinja: Jinja** rendering failed (e.g., missing variable)
└── WebhookError            ← network-level failure or timeout
    └── WebhookHTTPError    ← non-2xx HTTP response after all retries
        └── .status_code    ← the HTTP status code
```

```python
from teams_notifier import send_card, TeamsNotifierError, WebhookHTTPError, TemplateError

try:
    send_card(
        webhook_url=webhook_url,
        template_path="./templates/alert.json",
        variables={"title": "ETL Failed", "status": "FAILED"},
    )
except WebhookHTTPError as exc:
    print(f"HTTP {exc.status_code}: {exc}")
except TemplateError as exc:
    print(f"Template rendering failed: {exc}")
except TeamsNotifierError as exc:
    print(f"Notification failed: {exc}")
```

## Connector Integration

This is the primary use case: sending alarm notifications from a **:simple-prefect: Prefect** connector flow when an unhandled exception occurs.

### Step 1 — Add optional fields to the connector's config model (`config.py`)

```python
from pydantic_settings import BaseSettings

class MetaStoreConfig(BaseSettings):
    # ... existing fields ...
    teams_webhook_url: str | None = None
    teams_alert_template: str | None = None
```

Making both fields optional means the connector still works without Teams notifications — useful for local development.

### Step 2 — Add deployment parameters in **:simple-prefect: Prefect** config (`prefect.yaml`)

```yaml
deployments:
  - name: meta_store_sales_de_prod
    parameters:
      config:
        country: "DE"
        teams_webhook_url: "${TEAMS_ALERTS_WEBHOOK_URL}"
        teams_alert_template: "prefect/connectors/meta_store_sales/templates/alert.json"
        # ... rest of config ...
```

The `${ENV_VAR}` syntax is resolved at deploy time by **:simple-prefect: Prefect** from CI/CD environment variables — webhook URLs never appear in source control.

### Step 3 — Call `send_card()` in the flow's error handler (`main.py`)

```python
from datetime import datetime

from prefect import flow
from teams_notifier import send_card

from .config import MetaStoreConfig


@flow
def send_store_sales_to_meta(config: MetaStoreConfig) -> None:
    try:
        # ... existing flow logic ...
        pass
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
        raise  # Always re-raise the original exception
```

!!! warning "Always re-raise the exception"
    After calling `send_card()`, always `raise` the original exception. Never swallow it — **:simple-prefect: Prefect** must see the error to mark the flow run as failed and trigger its own alerting.

## CLI Usage

The `teams-notify` CLI is available after installing the package.

### `teams-notify send`

```
teams-notify send [OPTIONS]

Options:
  --webhook-url URL       Direct webhook URL
  --template-file PATH    Path to Jinja2 template JSON file
  -c, --config PATH       Path to YAML config file
  --channel NAME          Named channel from config
  --template NAME         Named template from config
  -v, --var KEY=VALUE     Template variable (repeatable)
```

### `teams-notify validate`

Validate a config file without sending anything:

```
teams-notify validate -c PATH
```

### `teams-notify list-channels`

List all named channels defined in a config file:

```
teams-notify list-channels -c PATH
```

### `teams-notify list-templates`

List all named templates defined in a config file:

```
teams-notify list-templates -c PATH
```

### Shell Examples

```bash
# Direct: webhook URL + template file + variables
teams-notify send \
  --webhook-url "$WEBHOOK_URL" \
  --template-file ./alert.json \
  -v title="ETL Failed" \
  -v status=FAILED \
  -v severity=high \
  -v timestamp="$(date -Iseconds)"

# Config-based: named channel and template
teams-notify send \
  -c teams_notifier.yaml \
  --channel alerts \
  --template alert_high \
  -v title="ETL Failed" \
  -v status=FAILED

# Validate config
teams-notify validate -c teams_notifier.yaml

# List available channels and templates
teams-notify list-channels -c teams_notifier.yaml
teams-notify list-templates -c teams_notifier.yaml
```

## Configuration

A YAML config file groups named webhook channels, template references, and global defaults.

### Config Reference

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `channels` | `dict` | yes | — | Named webhook destinations |
| `channels.<name>.webhook_url` | `str` | yes | — | Webhook URL or `${ENV_VAR}` |
| `channels.<name>.description` | `str` | no | — | Human-readable label |
| `templates` | `dict` | no | — | Named template references |
| `templates.<name>.path` | `str` | yes | — | Path to the **:simple-jinja: Jinja** template file |
| `templates.<name>.description` | `str` | no | — | Human-readable label |
| `defaults.timeout_seconds` | `int` | no | `30` | HTTP request timeout |
| `defaults.max_retries` | `int` | no | `3` | Maximum retry attempts |
| `defaults.retry_backoff_factor` | `float` | no | `2.0` | Exponential backoff multiplier |

### Example Config File

```yaml
channels:
  alerts:
    webhook_url: "${TEAMS_ALERTS_WEBHOOK_URL}"
    description: "Critical alerts channel"
  info:
    webhook_url: "${TEAMS_INFO_WEBHOOK_URL}"
    description: "Informational notifications"

templates:
  alert_high:
    path: "./templates/alert_high.json"
    description: "High-severity alert card"
  info_simple:
    path: "./templates/info_simple.json"
    description: "Simple informational card"

defaults:
  timeout_seconds: 30
  max_retries: 3
  retry_backoff_factor: 2.0
```

!!! warning "Never commit webhook URLs"
    Use `${ENV_VAR}` placeholders in config files. Environment variables are expanded automatically before parsing. In **:simple-prefect: Prefect** deployments, use `"${TEAMS_ALERTS_WEBHOOK_URL}"` in `prefect.yaml` — the value is injected from CI/CD secrets at deploy time.

## Template Authoring

Templates are **:simple-jinja: Jinja** files that render to valid Adaptive Card JSON. Variables are injected at render time.

### Minimal Template Example

```json
{
  "$schema": "https://adaptivecards.io/schemas/adaptive-card.json",
  "type": "AdaptiveCard",
  "version": "1.5",
  "body": [
    {
      "type": "TextBlock",
      "text": "{{ title | default('Alert') }}",
      "size": "Large",
      "weight": "Bolder",
      "color": "{% if severity == 'high' %}Attention{% else %}Default{% endif %}"
    },
    {
      "type": "FactSet",
      "facts": [
        { "title": "Status",    "value": "{{ status }}" },
        { "title": "Connector", "value": "{{ connector_name }}" },
        { "title": "Time",      "value": "{{ timestamp }}" }
      ]
    }
  ]
}
```

### Supported **:simple-jinja: Jinja** Syntax

| Feature | Example |
|---------|---------|
| Variables | `{{ status }}` |
| Default filter | `{{ value | default('N/A') }}` |
| String filters | `{{ name | upper }}`, `{{ name | lower }}` |
| Conditionals | `{% if severity == 'high' %}Attention{% else %}Default{% endif %}` |
| Loops | `{% for item in items %}...{% endfor %}` |

### Security

Templates run under **`SandboxedEnvironment`** with **`StrictUndefined`**:

- Access to **:simple-python: Python** builtins, file I/O, and `__class__`/`__mro__` attributes is blocked
- Referencing an undefined variable raises `TemplateError` immediately (no silent empty strings)
- Template files are trusted sources; `variables` may contain external/user-supplied data

### Adaptive Cards Designer

Use the [Adaptive Cards Designer](https://adaptivecards.io/designer/) to build and preview cards interactively before templating them.

!!! info "Supported card version: 1.5"
    Supported action types: `Action.OpenUrl`, `Action.ShowCard`, `Action.ToggleVisibility`.

    `Action.Submit` is **not** supported in **:material-microsoft-teams: Microsoft Teams** Incoming Webhooks.

## Example Templates

The `teams_notifier/examples/` directory contains ready-to-use templates:

| Template File | Purpose |
|------|---------|
| `alert_high.json` | High-severity alert with icon, conditional color, and a `FactSet` for details |
| `info_simple.json` | Simple informational card with a title and message body |
| `issue_card.json` | Issue tracker card using the `Table` layout element (based on MS Teams sample) |
| `config.yaml` | Reference configuration showing all supported fields with comments |

Copy the example templates as a starting point and customize them with **:simple-jinja: Jinja** variables.

## Rate Limits & Retry

### **:material-microsoft-teams: Microsoft Teams** Incoming Webhook Rate Limits

| Limit | Value |
|-------|-------|
| Requests per second | 4 |
| Requests per 30 seconds | 60 |
| Requests per hour | 100 |
| Requests per day | 1,800 |

### Retry Behavior

`teams_notifier` automatically retries on transient failures:

- **Retries on HTTP status codes:** `429`, `500`, `502`, `503`, `504`
- **Detects Teams-specific throttling:** **:material-microsoft-teams: Microsoft Teams** sometimes returns `200 OK` with a `429` payload in the body — this is detected and treated as a retryable error
- **Backoff schedule** (with default `max_retries=3`, `retry_backoff_factor=2.0`):

| Attempt | Delay |
|---------|-------|
| 1st retry | 1 s |
| 2nd retry | 2 s |
| 3rd retry | 4 s |

Configure these via the config file:

```yaml
defaults:
  max_retries: 3
  retry_backoff_factor: 2.0
```

If all retries are exhausted, `WebhookHTTPError` is raised with the final HTTP status code.

## Related Documentation

- [Standard Integration Pattern](sip.md)
- [**:simple-prefect: Prefect** Orchestration](../devops/prefect.md)
- [Adaptive Cards Designer](https://adaptivecards.io/designer/)
