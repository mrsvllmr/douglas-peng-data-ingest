"""Utility functions for Google Ads Store Sales connector.

This module provides helper functions for consent mapping, Google Ads
configuration generation, and state management SQL queries.

Note:
    Since PII data is already SHA-256 hashed in Snowflake, no hashing
    functions are needed. This module focuses on Google Ads configuration
    and state management helpers.

"""

from __future__ import annotations

import logging
import re
import sys
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from models import ConsentStatus

# Pattern for valid ISO 3166-1 alpha-2 country codes: exactly 2 uppercase letters
_COUNTRY_CODE_PATTERN = re.compile(r"^[A-Z]{2}$")

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from config import SnowflakeSourceConfig
    from google.ads.googleads.client import GoogleAdsClient
    from google.ads.googleads.v23.errors.types.errors import (
        GoogleAdsError,
        GoogleAdsFailure,
    )
    from google.protobuf.any_pb2 import Any as ProtoAny
    from google.rpc import status_pb2


def build_snowflake_query(
    source: SnowflakeSourceConfig,
    country_code: str,
    last_cursor: datetime | None = None,
    max_rows: int | None = None,
) -> str:
    """Build Snowflake query to fetch store sales transactions.

    Args:
        source: Snowflake source configuration.
        country_code: Country code to filter by.
        last_cursor: Last processed cursor value for incremental loading.
        max_rows: Maximum number of rows to fetch.

    Returns:
        SQL query string.

    """
    if not _COUNTRY_CODE_PATTERN.match(country_code):
        msg = (
            f"Invalid country_code {country_code!r}: "
            "must be exactly 2 uppercase letters (e.g. 'DE', 'NL')"
        )
        raise ValueError(msg)

    full_table = f"{source.database}.{source.schema_name}.{source.table_name}"

    query = f"""
        SELECT *
        FROM {full_table}
        WHERE COUNTRY = '{country_code}'
    """  # noqa: S608

    if last_cursor:
        # Convert to UTC and format for Snowflake timestamp comparison
        cursor_str = last_cursor.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")
        logger.info(
            "Adding incremental filter to query: %s >= '%s'",
            source.cursor_field,
            cursor_str,
        )
        query += f" AND {source.cursor_field} >= '{cursor_str}'"

    if source.start_date and not last_cursor:
        # Convert to UTC and format for Snowflake timestamp comparison
        start_date_str = source.start_date.astimezone(UTC).strftime(
            "%Y-%m-%d %H:%M:%S.%f",
        )
        logger.info(
            "Adding start date filter to query: %s >= '%s'",
            source.cursor_field,
            start_date_str,
        )
        query += f" AND {source.cursor_field} >= '{start_date_str}'"

    query += f" ORDER BY {source.cursor_field} ASC"

    if max_rows:
        logger.info("Adding row limit to query: LIMIT %s", max_rows)
        query += f" LIMIT {max_rows}"

    logger.debug("Constructed Snowflake query: %s", query)
    return query


def map_consent_status(value: str | None) -> ConsentStatus:
    """Map Snowflake consent values to Google Ads ConsentStatus.

    Args:
        value: Consent value from Snowflake (e.g., "Granted", "Denied", None).

    Returns:
        ConsentStatus enum value corresponding to the input.

    Example:
        >>> map_consent_status("Granted")
        <ConsentStatus.GRANTED: 'GRANTED'>
        >>> map_consent_status(None)
        <ConsentStatus.UNSPECIFIED: 'UNSPECIFIED'>

    """
    if value is None:
        return ConsentStatus.UNSPECIFIED
    normalized = value.strip().upper()
    if normalized == "GRANTED":
        return ConsentStatus.GRANTED
    if normalized == "DENIED":
        return ConsentStatus.DENIED
    return ConsentStatus.UNSPECIFIED


def generate_google_ads_config_dict(  # noqa: PLR0913
    developer_token: str,
    client_id: str,
    client_secret: str,
    refresh_token: str,
    login_customer_id: str,
    *,
    use_proto_plus: bool = False,
) -> dict[str, Any]:
    """Generate Google Ads configuration dictionary.

    Creates a configuration dictionary suitable for initializing the
    Google Ads client via `GoogleAdsClient.load_from_dict()`.

    Args:
        developer_token: Google Ads API developer token.
        client_id: OAuth 2.0 client ID.
        client_secret: OAuth 2.0 client secret.
        refresh_token: OAuth 2.0 refresh token.
        login_customer_id: Manager account ID (without hyphens).
        use_proto_plus: Whether to use proto-plus messages.

    Returns:
        Configuration dictionary for GoogleAdsClient.

    """
    return {
        "developer_token": developer_token,
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "login_customer_id": login_customer_id,
        "use_proto_plus": use_proto_plus,
    }


def configure_google_ads_logging(log_level: str) -> None:
    """Configure Google Ads API logging level.

    Adjusts the logging level for Google Ads client libraries to reduce
    noise in production or increase verbosity during development.

    Args:
        log_level: Desired log level ("DEBUG", "INFO", "WARNING").

    """
    level = getattr(logging, log_level.upper(), logging.INFO)

    # Configure Google Ads library loggers
    google_ads_logger = logging.getLogger("google.ads.googleads.client")
    google_ads_logger.setLevel(level)

    # Add a handler to send Google Ads logs to stdout only if none is attached yet.
    # In long-lived workers the function may be called multiple times; adding a handler
    # unconditionally would cause every log record to be emitted N times.
    if not google_ads_logger.handlers:
        google_ads_logger.addHandler(logging.StreamHandler(sys.stdout))


def log_google_ads_failures(
    client: GoogleAdsClient,
    status: status_pb2.Status,
) -> None:
    """Print the details for partial failure errors and warnings.

    Both partial failure errors and warnings are returned as Status instances,
    which include serialized GoogleAdsFailure objects. Here we deserialize
    each GoogleAdsFailure and print the error details it includes.

    Args:
        client: An initialized Google Ads API client.
        status: a google.rpc.Status instance.

    """
    detail: ProtoAny
    for detail in status.details:
        google_ads_failure: GoogleAdsFailure = client.get_type("GoogleAdsFailure")
        # Retrieve the class definition of the GoogleAdsFailure instance
        # with type() in order to use the "deserialize" class method to parse
        # the detail string into a protobuf message instance.
        failure_instance = type(google_ads_failure).deserialize(
            detail.value,
        )
        error: GoogleAdsError
        for error in failure_instance.errors:
            logger.warning(
                (
                    "A partial failure or warning at index %s occurred.\n"
                    "Message: %s\n"
                    "Code: %s\n"
                    "Full context: %s"
                ),
                error.location.field_path_elements[0].index,
                error.message,
                error.error_code,
                str(error.location.field_path_elements),
            )
