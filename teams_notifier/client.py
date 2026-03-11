"""HTTP client for posting Adaptive Card payloads to Teams Incoming Webhooks."""

from __future__ import annotations

import logging
import time
from typing import Any
from urllib.parse import urlparse

import requests

from teams_notifier.exceptions import WebhookError, WebhookHTTPError

_LOG = logging.getLogger(__name__)

# HTTP status codes that trigger retry
_RETRY_STATUS_CODES = frozenset({429, 500, 502, 503, 504})

# String indicating a rate-limit error in the response body (Teams-specific)
_TEAMS_429_BODY_MARKER = "Microsoft Teams endpoint returned HTTP error 429"

# Minimum initial backoff in seconds
_INITIAL_BACKOFF_SECONDS = 1.0


def _mask_url(url: str) -> str:
    """Return a masked version of a webhook URL for safe logging.

    Keeps the scheme and host but replaces the path with '***'.

    Args:
        url: The full webhook URL.

    Returns:
        Masked URL string, e.g. ``https://example.webhook.office.com/***``.

    """
    try:
        parsed = urlparse(url)
    except Exception:  # noqa: BLE001
        return "***"
    else:
        return f"{parsed.scheme}://{parsed.netloc}/***"


class TeamsWebhookClient:
    """HTTP client for sending Adaptive Cards to Teams Incoming Webhooks.

    Handles retry with exponential backoff on 429 and 5xx responses.
    Never logs the full webhook URL.

    Args:
        timeout: Request timeout in seconds.
        max_retries: Maximum number of retry attempts after the initial failure.
        backoff_factor: Multiplier for exponential backoff between retries.

    """

    def __init__(
        self,
        *,
        timeout: int = 30,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
    ) -> None:
        """Initialise the HTTP client.

        Args:
            timeout: Request timeout in seconds.
            max_retries: Maximum number of retry attempts after the initial failure.
            backoff_factor: Multiplier for exponential backoff between retries.

        """
        self._timeout = timeout
        self._max_retries = max_retries
        self._backoff_factor = backoff_factor
        self._session = requests.Session()
        self._session.headers.update({"Content-Type": "application/json"})

    def send(self, webhook_url: str, payload: dict[str, Any]) -> dict[str, Any]:
        """POST an Adaptive Card payload to a Teams webhook URL.

        Retries on 429 and server errors (5xx) with exponential backoff.
        Also detects Teams-specific 429 responses buried in a 200 body.

        Args:
            webhook_url: The Teams Incoming Webhook URL.
            payload: The JSON payload dict to POST.

        Returns:
            Dict with keys: ``status_code`` (int), ``success`` (bool),
            ``retries`` (int).

        Raises:
            WebhookHTTPError: If all retry attempts fail with HTTP errors.
            WebhookError: On network-level errors (timeout, connection refused).

        """
        masked = _mask_url(webhook_url)
        attempt = 0
        last_status = 0

        while attempt <= self._max_retries:
            try:
                _LOG.debug("Sending card to %s (attempt %d)", masked, attempt + 1)
                response = self._session.post(
                    webhook_url,
                    json=payload,
                    timeout=self._timeout,
                )  # type: ignore[misc]
            except requests.Timeout as exc:
                msg = f"Request to {masked} timed out"
                raise WebhookError(msg) from exc
            except requests.ConnectionError as exc:
                msg = f"Connection error sending to {masked}: {exc}"
                raise WebhookError(msg) from exc

            last_status = response.status_code

            # Detect Teams-specific 429 buried in a 200 body
            if response.status_code == 200 and _TEAMS_429_BODY_MARKER in response.text:  # noqa: PLR2004
                _LOG.warning("Teams rate limit detected in response body, retrying...")
                last_status = 429
            elif response.status_code not in _RETRY_STATUS_CODES:
                if response.status_code >= 400:  # noqa: PLR2004
                    msg = f"Webhook returned HTTP {response.status_code} for {masked}"
                    raise WebhookHTTPError(
                        status_code=response.status_code,
                        message=msg,
                    )
                # Success (2xx)
                _LOG.info("Card sent successfully to %s", masked)
                return {
                    "status_code": response.status_code,
                    "success": True,
                    "retries": attempt,
                }

            attempt += 1
            if attempt <= self._max_retries:
                backoff = _INITIAL_BACKOFF_SECONDS * (
                    self._backoff_factor ** (attempt - 1)
                )
                _LOG.warning(
                    "HTTP %d from %s, retrying in %.1fs (attempt %d/%d)",
                    last_status,
                    masked,
                    backoff,
                    attempt,
                    self._max_retries,
                )
                time.sleep(backoff)

        msg = (
            f"All {self._max_retries + 1} attempts failed for {masked},"
            f" last status: {last_status}"
        )
        raise WebhookHTTPError(status_code=last_status, message=msg)
