"""Jinja2 template rendering for Adaptive Card JSON templates.

Provides :class:`TemplateRenderer` for loading JSON files containing Jinja2
placeholders, substituting variables, and returning a parsed dict ready for
use as an Adaptive Card payload.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from jinja2 import StrictUndefined
from jinja2 import TemplateError as Jinja2TemplateError
from jinja2.sandbox import SandboxedEnvironment

from teams_notifier.exceptions import TemplateError

# Encoding used when reading template files from disk.
TEMPLATE_FILE_ENCODING = "utf-8"


class TemplateRenderer:
    """Render Jinja2 Adaptive Card templates with variable substitution.

    Uses a :class:`jinja2.sandbox.SandboxedEnvironment` with
    :class:`jinja2.StrictUndefined` so that any template variable that is
    referenced but not supplied raises a
    :class:`~teams_notifier.exceptions.TemplateError` immediately rather than
    silently producing an empty string.
    """

    def __init__(self) -> None:
        """Initialize the renderer with a sandboxed Jinja2 environment."""
        self._env = SandboxedEnvironment(undefined=StrictUndefined)

    def render(
        self,
        template_path: str | Path,
        variables: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Render a Jinja2 template file with the given variables.

        Args:
            template_path: Path to the Jinja2 template JSON file.
            variables: Template variables to substitute. ``None`` or an empty
                dict renders the template as-is, which is appropriate for
                static cards that contain no placeholders.

        Returns:
            Parsed dict from the rendered template.

        Raises:
            TemplateError: If the file is not found, Jinja2 rendering fails,
                or the rendered output is not valid JSON.

        """
        path = Path(template_path)
        try:
            template_str = path.read_text(encoding=TEMPLATE_FILE_ENCODING)
        except FileNotFoundError as exc:
            msg = f"Template file not found: {path}"
            raise TemplateError(msg) from exc

        return self.render_string(template_str, variables)

    def render_string(
        self,
        template_str: str,
        variables: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Render a Jinja2 template string with the given variables.

        Args:
            template_str: Jinja2 template content as a string.
            variables: Template variables to substitute. ``None`` or an empty
                dict renders the template as-is.

        Returns:
            Parsed dict from the rendered template.

        Raises:
            TemplateError: If Jinja2 rendering fails or the rendered output is
                not valid JSON.

        """
        ctx = variables or {}
        try:
            template = self._env.from_string(template_str)
            rendered = template.render(**ctx)
        except Jinja2TemplateError as exc:
            msg = f"Template rendering failed: {exc}"
            raise TemplateError(msg) from exc

        try:
            return json.loads(rendered)  # type: ignore[no-any-return]
        except json.JSONDecodeError as exc:
            msg = f"Rendered template is not valid JSON: {exc}"
            raise TemplateError(msg) from exc
