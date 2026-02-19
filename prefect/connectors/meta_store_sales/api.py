"""Meta Conversions API client for sending offline conversion events.

This module provides a client for interacting with Meta's Conversions API to send
offline store sales data. It handles authentication, batching, retries, and error
handling according to Meta's API specifications.
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any

import requests
from models import MetaCredentialsBlock

from prefect import get_run_logger
from prefect.exceptions import MissingContextError

if TYPE_CHECKING:
    from config import MetaApiConfig
    from models import MetaEventBatch


class MetaConversionsAPIClient:
    """Client for Meta Conversions API.

    Sends offline conversion events to Meta's dataset via the Conversions API.
    Handles authentication, retries, and error handling.

    Attributes:
        config: Meta API configuration.
        dataset_id: Meta dataset ID (loaded from block).
        access_token: Meta API access token (loaded from block).
        base_url: Base URL for Meta Graph API.

    """

    def __init__(self, config: MetaApiConfig) -> None:
        """Initialize Meta Conversions API client.

        Args:
            config: Meta API configuration.

        """
        self.config = config
        self.dataset_id: str | None = None
        self.access_token: str | None = None
        self.base_url = f"https://graph.facebook.com/{config.api_version}"

    def _load_credentials(self) -> None:
        """Load credentials from custom MetaCredentialsBlock.

        Loads Meta API credentials (dataset_id, access_token) from a
        Prefect block specified by config.credentials_block_name.

        Raises:
            ValueError: If block cannot be loaded or is missing required fields.

        """
        block = MetaCredentialsBlock.load(self.config.credentials_block_name)
        self.dataset_id = block.dataset_id
        self.access_token = block.access_token.get_secret_value()

    def _build_api_url(self) -> str:
        """Build the API endpoint URL.

        Returns:
            Full API endpoint URL for sending events.

        Raises:
            ValueError: If dataset_id is not loaded.

        """
        if not self.dataset_id:
            msg = "dataset_id not loaded from credentials block"
            raise ValueError(msg)

        return f"{self.base_url}/{self.dataset_id}/events"

    def _send_with_retry(
        self,
        url: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Send request with retry logic for transient errors.

        Retries on:
        - 429 Too Many Requests (rate limiting)
        - 5xx Server errors
        - Network errors (timeouts, connection errors)

        Uses exponential backoff: 2^attempt seconds.

        Args:
            url: API endpoint URL.
            payload: Request payload.

        Returns:
            Response JSON from API.

        Raises:
            requests.HTTPError: If request fails after all retries.
            requests.RequestException: If network error occurs after all retries.

        """
        try:
            logger = get_run_logger()
        except MissingContextError:
            # Fallback for tests or non-Prefect context
            logger = None

        max_retries = self.config.max_retries

        for attempt in range(max_retries + 1):
            try:
                response = requests.post(url, json=payload, timeout=30)
                response.raise_for_status()
                return response.json()

            except requests.HTTPError as e:
                # Retry on rate limits (429) and server errors (5xx)
                if hasattr(e.response, "status_code"):
                    status = e.response.status_code
                    if status in (429, 500, 502, 503, 504) and attempt < max_retries:
                        delay = 2**attempt
                        if logger:
                            logger.warning(
                                "HTTP %d error, retrying in %d seconds (attempt %d/%d)",
                                status,
                                delay,
                                attempt + 1,
                                max_retries,
                            )
                        time.sleep(delay)
                        continue
                # Don't retry on 4xx client errors or final attempt
                raise

            except requests.RequestException as e:
                # Retry on network errors
                if attempt < max_retries:
                    delay = 2**attempt
                    if logger:
                        logger.warning(
                            "Network error: %s, retrying in %d seconds (attempt %d/%d)",
                            str(e),
                            delay,
                            attempt + 1,
                            max_retries,
                        )
                    time.sleep(delay)
                    continue
                raise

        # Should never reach here
        msg = "Retry logic error: exceeded max_retries without raising"
        raise RuntimeError(msg)

    def send_events(
        self,
        event_batch: MetaEventBatch,
    ) -> dict[str, Any]:
        """Send batch of events to Meta Conversions API.

        Args:
            event_batch: Batch of events to send.

        Returns:
            Response from Meta API with event count and status.

        Raises:
            ValueError: If batch size exceeds 1000 events or credentials not loaded.
            requests.HTTPError: If API request fails after retries.

        """
        # Validate batch size
        if len(event_batch.data) > self.config.api_batch_size:
            msg = (
                f"Batch size {len(event_batch.data)} "
                f"exceeds limit {self.config.api_batch_size}"
            )
            raise ValueError(msg)

        if not self.access_token:
            msg = "access_token not loaded from credentials block"
            raise ValueError(msg)

        # Build request
        url = self._build_api_url()

        # Serialize events to dicts
        events_data = [
            event.model_dump(exclude_none=True) for event in event_batch.data
        ]

        payload: dict[str, Any] = {
            "data": events_data,
            "access_token": self.access_token,
        }

        # Add test event code if provided
        if self.config.test_event_code:
            payload["test_event_code"] = self.config.test_event_code

        # Send request with retry logic
        return self._send_with_retry(url, payload)
