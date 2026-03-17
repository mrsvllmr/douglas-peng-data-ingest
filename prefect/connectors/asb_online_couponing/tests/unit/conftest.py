"""Shared test fixtures for ASB Online Couponing unit tests."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from config import AsbOnlineCouponingConfig, ServiceBusSource, SnowflakeDestination


def make_mock_message(  # noqa: PLR0913
    message_id: str = "test-message-id",
    body: str = '{"key": "value"}',
    enqueued_time_utc: datetime | None = None,
    sequence_number: int = 1,
    delivery_count: int = 1,
    application_properties: dict | None = None,
) -> MagicMock:
    """Create a mock ServiceBusReceivedMessage for testing."""
    msg = MagicMock()
    msg.message_id = message_id
    msg.__str__ = MagicMock(return_value=body)
    msg.enqueued_time_utc = enqueued_time_utc or datetime(
        2026,
        1,
        1,
        12,
        0,
        0,
        tzinfo=UTC,
    )
    msg.sequence_number = sequence_number
    msg.delivery_count = delivery_count
    msg.application_properties = application_properties or {}
    return msg


@pytest.fixture
def service_bus_source() -> ServiceBusSource:
    """Return a ServiceBusSource for testing."""
    return ServiceBusSource(
        connection_string_block_name="asb-oc-datalake-coupon-dev",
        topic_name="oc-datalake-coupon",
        max_message_count=10,
        max_wait_time=5,
    )


@pytest.fixture
def snowflake_destination() -> SnowflakeDestination:
    """Return a SnowflakeDestination for testing."""
    return SnowflakeDestination(
        snowflake_block_name="snowflake-asb-online-couponing-connector-dev",
        schema_contract={
            "tables": "evolve",
            "columns": "evolve",
            "data_type": "evolve",
        },
        write_disposition="merge",
    )


@pytest.fixture
def connector_config(
    service_bus_source: ServiceBusSource,
    snowflake_destination: SnowflakeDestination,
) -> AsbOnlineCouponingConfig:
    """Return a minimal AsbOnlineCouponingConfig for testing."""
    return AsbOnlineCouponingConfig(
        dataset_name="asb_online_couponing",
        table_name="oc_datalake_coupon",
        env="DEV",
        service_bus_config=service_bus_source,
        snowflake_config=snowflake_destination,
        dev_mode=True,
        max_messages=10,
    )
