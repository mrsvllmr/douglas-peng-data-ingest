# :simple-python: Python code style guide

## 🎯 Goal

This guide outlines the formatting and linting standards enforced automatically through our CI checks using [**:simple-ruff: Ruff**](https://docs.astral.sh/ruff/) in **Azure Pipelines**.

To maintain clean, consistent, and idiomatic **:simple-python: Python** code across the [`PENG-data-ingest-framework`](https://dglecom@dev.azure.com/dglecom/DataHub/_git/PENG-data-ingest-framework) codebase using automated [**linting** (`ruff check`)](https://docs.astral.sh/ruff/linter/) and [**formatting** (`ruff format`)](https://docs.astral.sh/ruff/formatter/).

**Ruff** enforces rules from a variety of Python style tools, including:

- **Flake8**: `E`, `F`, `W`, `A`
- **Pylint**: `PLC`, `PLE`, `PLW`
- **isort**: `I`
- And [_more_](https://docs.astral.sh/ruff/rules/)

---

## :simple-ruff: Ruff Configuration

We basically made the following changes to the default configuration in `pyproject.toml`:

```toml
[tool.ruff]
target-version = "py311" # (2)

[tool.ruff.lint]
select = ["ALL"] # (1)
ignore = []
```

1. Ruff supports over **800 lint rules**. For a full overview see [**Rules documentation**](https://docs.astral.sh/ruff/rules/).
2. We use Python `~=3.11.1` as our `requires-python` in `pyproject.toml`.

!!! info "Why we’re enabling all Ruff rules in our Python project."

    We've decided to enable all Ruff rules (like `pycodestyle`, `pyflakes`, `isort`, `mccabe`, `pylint`, etc.) in our Python project to enforce consistent code standards. This means Ruff will now apply every available linting, style, and best-practice rule it supports. The goal is to catch more issues early, reduce code review friction, and maintain a clean, high-quality codebase.

    You can run `ruff check .` to see violations and `ruff check . --fix` to auto-fix many of them. If any rule causes problems or false positives, we can review and selectively disable it with `ignore = []` – but only with a **solid reason**.

## 🔄 Auto-Fix Before Commit
Ruff can automatically fix many issues. Before committing code, run:

```bash
ruff check . --fix
```

* Use an editor with Ruff support (e.g., :material-microsoft-visual-studio-code: VS Code + [**Ruff**](https://marketplace.visualstudio.com/items?itemName=charliermarsh.ruff) extension)
* Add Ruff to your :simple-precommit: [`pre-commit`](https://pre-commit.com) hooks for local checks
* If a rule is too strict or inappropriate, start a **team discussion** before modifying the config

## ☑️ Code Style Requirements

Here are the **key style rules** to follow — all are checked via pull request checks (pr) in [**:material-microsoft-azure-devops: Azure Pipelines**](../devops/pr_checks.md). If any rule violation is detected, the pipeline will **fail**.

!!! tip "`ruff` Results Visible in Azure Pipelines Output"

    🔍 **Reminder**: You can view Ruff check results directly in the [**:material-microsoft-azure-devops: Azure Pipelines**](../devops/pr_checks.md) output – check the logs of step `ruff` if your pipeline run fails due to linting issues.

    <figure markdown>
    ![Azure DevOps Ruff CI Check](./assets/ado_ruff.png){ width="700px" }
    <figcaption></figcaption>
    </figure>

This is ^^not intended^^ to be an explanation of all enforced rules. For a **full overview** see [**Rules documentation**](https://docs.astral.sh/ruff/rules/).

### 1. Imports
Use absolute imports unless a relative import is required.

* Sort imports in this order:
    1. Standard library
    2. Third-party packages
    3. Local application code
* Remove unused imports.

```python
# ✅ Good
import os
import requests
from myapp.utils import do_thing

# ❌ Bad
import os, sys
from . import *
```

### 2. Code Formatting
* Follows [**PEP 8**](https://peps.python.org/pep-0008/)
* One statement per line
* No trailing whitespace
* Indentation: **4 spaces**
* Max line length: **88 characters** (default)

### 3. Naming Conventions
* Variables/functions: `snake_case`
* Classes: `CamelCase`
* Constants: `ALL_CAPS`

```python
# ✅ Good
def calculate_total():
    pass

# ❌ Bad
def CalculateTotal():
    pass
```

### 4. Error Handling
* Catch specific exceptions
* Avoid bare `except:` clauses

```python
# ✅ Good
try:
    do_something()
except ValueError:
    handle_error()

# ❌ Bad
try:
    do_something()
except:
    pass
```

### 5. Type Hints
* Required for all public functions and methods
* Use modern annotations (e.g., `list[int]`, `dict[str, Any]`)

```python
from typing import Any

def process(data: list[str]) -> dict[str, Any]:
    ...
```

### 6. Code Quality
* No unused code, variables, or imports
* Avoid duplicate logic
* Replace `print()` with `logging`
* Prefer comprehensions over loops where appropriate
* Use modern Python syntax (e.g., f-strings, `:=`, `pathlib`, etc.)