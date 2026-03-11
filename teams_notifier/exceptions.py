"""Custom exception hierarchy for the teams_notifier package.

All exceptions raised by this package are subclasses of :class:`TeamsNotifierError`,
enabling callers to catch any package error with a single ``except`` clause.
"""

from __future__ import annotations


class TeamsNotifierError(Exception):
    """Base exception for all teams_notifier errors.

    Catch this class to handle any error raised by the package.
    """


class ConfigError(TeamsNotifierError):
    """Raised when configuration is invalid or a required file is missing."""


class TemplateError(TeamsNotifierError):
    """Raised when an Adaptive Card template cannot be rendered."""


class WebhookError(TeamsNotifierError):
    """Raised when a webhook request fails due to a network or timeout error."""


class WebhookHTTPError(WebhookError):
    """Raised when the Teams webhook endpoint returns a non-2xx HTTP status.

    Attributes:
        status_code: The HTTP status code returned by the server.

    Example:
        >>> raise WebhookHTTPError(status_code=429, message="Too Many Requests")
        Traceback (most recent call last):
            ...
        teams_notifier.exceptions.WebhookHTTPError: Too Many Requests

    """

    def __init__(self, *, status_code: int, message: str) -> None:
        """Initialise with the HTTP status code and a human-readable message.

        Args:
            status_code: The HTTP status code returned by the server.
            message: A short description of the error condition.

        """
        super().__init__(message)
        self.status_code = status_code
