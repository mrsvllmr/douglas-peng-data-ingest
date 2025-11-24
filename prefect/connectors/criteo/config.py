"""Criteo API Client and Snowflake Configuration.

This module provides classes for:
1. Interacting with Criteo Retail Media API with robust error handling
2. Managing Snowflake database connection configuration
"""

import os
import time
from datetime import UTC, datetime, timedelta

import requests
from prefect_snowflake.database import SnowflakeConnector

from prefect.blocks.system import Secret
from prefect.logging import get_run_logger


class CriteoAPIClient:
    """Client for interacting with Criteo Retail Media API with robust error handling.

    This client handles all aspects of Criteo API communication, including:
    - Authentication and token management
    - API request execution with retry logic
    - Rate limiting compliance
    - Error handling for various HTTP status codes

    The client supports multiple Criteo API endpoints and implements best practices
    for reliable data extraction from the Retail Media platform.
    """

    def __init__(
        self,
        client_id: str,
        client_secret: str | None = None,
        api_version: str = "2025-07",
        timeout: int = 720,
        max_retries: int = 3,
    ) -> None:
        """Initialize the Criteo API client.

        Args:
            client_id: Criteo API client ID
            client_secret: Client secret for authentication
            api_version: API version string, defaults to "2025-07"
            timeout: Request timeout in seconds
            max_retries: Maximum number of retry attempts for failed requests

        """
        self.client_id = client_id
        self.client_secret = client_secret
        self.api_version = api_version
        self.timeout = timeout
        self.max_retries = max_retries
        self.base_url = f"https://api.criteo.com/{api_version}/retail-media"
        self.session = requests.Session()
        self.access_token = None
        self.logger = get_run_logger()
        self.token_expiry = None

        secret_block = Secret.load("criteo-api-key")
        self.client_secret = secret_block.get()


    def _is_token_expired(self) -> bool:
        """Check if the current access token has expired.

        Includes a 5-minute buffer before actual expiration to prevent
        token expiration during active requests.

        Returns:
            bool: True if token is expired or missing, False otherwise

        """
        if self.token_expiry is None:
            return True
        # 5-minute buffer before expiration
        return datetime.now(tz=UTC) >= self.token_expiry - timedelta(minutes=5)

    def _ensure_token(self) -> None:
        """Ensure a valid access token is available.

        Checks if token exists and is not expired. If needed,
        fetches a new token automatically.
        """
        if self.access_token is None or self._is_token_expired():
            self._fetch_access_token()

    def _fetch_access_token(self) -> None:
        """Fetch a new access token from the Criteo API.

        Updates the session headers with the new token and sets
        an expiration time (15 minutes from now).
        """
        self.logger.info("Fetching new access token...")
        token_data = self.generate_token()
        self.access_token = token_data.get("access_token")
        # Set token expiration to 15 minutes (900 seconds)
        self.token_expiry = datetime.now(tz=UTC) + timedelta(seconds=900)
        self.session.headers.update({"Authorization": f"Bearer {self.access_token}"})

    def request(
        self,
        method: str,
        endpoint: str,
        params: dict[str] | None = None,
        json_data: dict[str] | None = None,
    ) -> requests.Response:
        """Execute an HTTP request with error handling and retry logic.

        This method handles common API errors like rate limiting and authentication
        failures with automatic retries and token refreshing.

        Args:
            method: HTTP method to use (GET, POST, etc.)
            endpoint: API endpoint path to call
            params: Optional query parameters
            json_data: Optional JSON data for request body

        Returns:
            Response object from the successful request

        Raises:
            requests.exceptions.RequestException: If all retry attempts fail

        """
        self._ensure_token()
        url = f"{self.base_url}/{endpoint}"

        retry_count = 0
        retry_delay = 5

        while retry_count <= self.max_retries:
            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json_data,
                    timeout=self.timeout,
                )

                # Token refresh for 401
                if response.status_code == 401:  # noqa: PLR2004
                    self.logger.info("Authentication token expired, refreshing")
                    self._fetch_access_token()
                    continue

                # Rate Limit Handling
                if response.status_code == 429:  # noqa: PLR2004
                    wait_time = 65  # Standard wait time for rate limit
                    self.logger.info(
                        "Rate limit exceeded, waiting for %s seconds", wait_time,
                    )
                    time.sleep(wait_time)
                    continue

                # Server Errors
                if 500 <= response.status_code < 600:  # noqa: PLR2004
                    retry_count += 1
                    if retry_count <= self.max_retries:
                        wait_time = retry_delay * retry_count
                        self.logger.warning(
                            "Server error %s, retrying in %ss (attempt %s/%s)",
                            response.status_code,
                            wait_time,
                            retry_count,
                            self.max_retries,
                        )
                        time.sleep(wait_time)
                        continue

                    # If max retries reached, raise the error
                    self.logger.error(
                        "Max retries reached for server error %s",
                        response.status_code,
                    )
                    response.raise_for_status()

                # API Errors
                if response.status_code >= 400:  # noqa: PLR2004
                    self.logger.error(
                        "API error: %s - %s",
                        response.status_code,
                        response.text[:200],
                    )
                    response.raise_for_status()

                # Return the response for successful request
                # Set encoding to UTF-8 for correct
                # characters (L'Oréal enconding problem)
                response.encoding = "utf-8"
                return response  # noqa: TRY300

            except requests.exceptions.RequestException as e:
                retry_count += 1
                if retry_count <= self.max_retries:
                    wait_time = retry_delay * retry_count
                    self.logger.warning(
                        "Request error: %s. Retrying in %ss (attempt %s/%s)",
                        str(e),
                        wait_time,
                        retry_count,
                        self.max_retries,
                    )
                    time.sleep(wait_time)
                else:
                    self.logger.exception(
                        "Max retries reached after request error:",
                    )
                    raise

        msg = "Request failed with no specific error after all retries."
        raise RuntimeError(msg)

    def get_json(self, endpoint: str, params: dict | None = None) -> dict | None:
        """Execute a GET request and return the JSON response.

        Args:
            endpoint: API endpoint path to call
            params: Optional query parameters

        Returns:
            JSON response as a Python object or None if parsing fails

        """
        response = self.request("GET", endpoint, params=params)

        try:
            return response.json()
        except requests.exceptions.JSONDecodeError:
            self.logger.exception("Invalid JSON response: %s", response.text[:200])
            return None

    def post_json(self, endpoint: str, data: dict) -> dict | None:
        """Execute a POST request and return the JSON response."""
        response = self.request(
            "POST",
            endpoint,
            json_data=data,
        )

        try:
            return response.json()
        except requests.exceptions.JSONDecodeError:
            self.logger.exception("Invalid JSON response: %s", response.text[:200])
            return None

    def get_paginated_results(
        self,
        endpoint: str,
        page_size: int | None = None,
    ) -> list:
        """Retrieve paginated results from an endpoint.

        This method automatically handles pagination by making multiple requests
        and combining the results into a single list.

        Args:
            endpoint: API endpoint path to call
            page_size: Optional page size to request

        Returns:
            Combined list of all data objects from all pages

        """
        page_index = 0
        all_data = []

        while True:
            params = {"pageIndex": page_index}
            if page_size:
                params["pageSize"] = page_size

            result = self.get_json(endpoint, params=params)

            if not result:
                break

            data = result.get("data", [])
            metadata = result.get("metadata", {})
            total_pages = metadata.get("totalPages", 1)
            current_page = metadata.get("currentPageIndex", 0)

            all_data.extend(data)

            if current_page >= total_pages - 1 or total_pages <= 1:
                break

            page_index += 1

        return all_data

    def generate_token(self) -> dict:
        """Generate a new OAuth token for authentication.

        Uses client credentials flow to obtain an access token from Criteo's
        authentication endpoint.

        Returns:
            dict: Dictionary containing the access token and related information

        """
        payload = {
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "grant_type": "client_credentials",
        }
        headers = {
            "Content-Type": "application/x-www-form-urlencoded",
        }
        response = requests.post(
            url="https://api.criteo.com/oauth2/token",
            data=payload,
            headers=headers,
            timeout=60,
        )
        return response.json()


class SnowflakeConfig:
    """Configuration for Snowflake destination."""

    def __init__(
        self,
        target_database: str,
    ) -> None:
        """Initialize Snowflake configuration."""
        self.target_database = target_database
        if self.target_database == "stg_prd":
            self.snowflake_destination_block = "snowflake-criteo-connector-prd"
        else:
            self.snowflake_destination_block = "snowflake-criteo-connector-dev"

    def set_snowflake_credentials(self) -> None:
        """Create a dictionary of Snowflake credentials."""
        self.snowflake_connector = SnowflakeConnector.load(
            self.snowflake_destination_block,
        )
        prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
        os.environ[f"{prefix}_HOST"] = self.snowflake_connector.credentials.account
        os.environ[f"{prefix}_DATABASE"] = self.snowflake_connector.database
        os.environ[f"{prefix}_SCHEMA"] = self.snowflake_connector.schema_
        os.environ[f"{prefix}_USERNAME"] = self.snowflake_connector.credentials.user
        os.environ[f"{prefix}_ROLE"] = self.snowflake_connector.credentials.role
        os.environ[f"{prefix}_WAREHOUSE"] = self.snowflake_connector.warehouse
        os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
            self.snowflake_connector.credentials.private_key_passphrase.get_secret_value()
        )
        os.environ[f"{prefix}_PRIVATE_KEY"] = (
            self.snowflake_connector.credentials.private_key.get_secret_value().decode(
                "utf-8",
            )
        )
