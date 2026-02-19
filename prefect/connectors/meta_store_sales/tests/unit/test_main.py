"""Unit tests for main flow and tasks.

Tests cover:
- fetch_orders_from_snowflake: Fetch orders from Snowflake with/without cursor
- transform_to_events: Transform Snowflake rows to MetaEvent objects
- send_events_batch: Send events to Meta API in batches
- create_run_artifact: Create Prefect table artifact
- send_store_sales_to_meta: Main flow orchestration
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from api import MetaConversionsAPIClient
from config import (
    MetaApiConfig,
    MetaStoreConfig,
    SnowflakeSourceConfig,
    SnowflakeStateConfig,
)
from main import (
    create_run_artifact,
    fetch_orders_from_snowflake,
    send_events_batch,
    send_store_sales_to_meta,
    transform_to_events,
)
from models import (
    CustomData,
    MetaEvent,
    MetaEventBatch,
    UserData,
)
from state import RunMetrics, StateManager


@pytest.fixture
def meta_store_config() -> MetaStoreConfig:
    """Fixture providing MetaStoreConfig for testing."""
    return MetaStoreConfig(
        country="DE",
        meta_api=MetaApiConfig(
            credentials_block_name="test-meta-credentials",
            api_batch_size=1000,
            api_version="v21.0",
            max_retries=3,
        ),
        snowflake_source=SnowflakeSourceConfig(
            connector_block_name="test-snowflake-source",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="STORE_SALES",
        ),
        snowflake_state=SnowflakeStateConfig(
            connector_block_name="test-snowflake-state",
            database="STG_DEV",
            table_schema="META_STORE_SALES",
            table="CONNECTOR_STATE",
        ),
        start_date=datetime(2024, 1, 1, tzinfo=UTC),
    )


@pytest.fixture
def sample_snowflake_rows() -> list[dict]:
    """Fixture providing sample Snowflake rows."""
    # Use recent timestamp (1 hour ago) to pass 62-day validation
    recent_timestamp = datetime.fromtimestamp(int(time.time()) - 3600, tz=UTC)
    return [
        {
            "ORDER_ID": "order_001",
            "CONVERSION_TIME": recent_timestamp,
            "EMAIL": "test@example.com",
            "MOBILE_PHONE_NUMBER": "+1234567890",
            "FIRST_NAME": "John",
            "LAST_NAME": "Doe",
            "COUNTRY": "DE",
            "CONVERSION_VALUE": 100.0,
            "CONVERSION_CURRENCY": "EUR",
            "STORE_DATA": '{"store_code": "store_de_001"}',
            "PURCHASE_CONTENTS": '[{"id": "prod_001", "quantity": 2, "price": 50.0, "brand": "BrandA"}]',  # noqa: E501
        },
        {
            "ORDER_ID": "order_002",
            "CONVERSION_TIME": recent_timestamp,
            "EMAIL": "test2@example.com",
            "MOBILE_PHONE_NUMBER": "+0987654321",
            "FIRST_NAME": "Jane",
            "LAST_NAME": "Smith",
            "COUNTRY": "DE",
            "CONVERSION_VALUE": 200.0,
            "CONVERSION_CURRENCY": "EUR",
            "STORE_DATA": '{"store_code": "store_de_002"}',
            "PURCHASE_CONTENTS": '[{"id": "prod_002", "quantity": 1, "price": 200.0, "brand": "BrandB"}]',  # noqa: E501
        },
    ]


@pytest.fixture
def sample_snowflake_rows_with_invalid() -> list[dict]:
    """Fixture providing sample Snowflake rows with some invalid data."""
    # Use recent timestamp (1 hour ago) for valid rows
    recent_timestamp = datetime.fromtimestamp(int(time.time()) - 3600, tz=UTC)
    # Use old timestamp (100 days ago) for invalid rows
    old_timestamp = datetime.fromtimestamp(
        int(time.time()) - (100 * 24 * 60 * 60),
        tz=UTC,
    )

    return [
        {
            "ORDER_ID": "order_001",
            "CONVERSION_TIME": recent_timestamp,
            "EMAIL": "test@example.com",
            "MOBILE_PHONE_NUMBER": "+1234567890",
            "FIRST_NAME": "John",
            "LAST_NAME": "Doe",
            "COUNTRY": "DE",
            "CONVERSION_VALUE": 100.0,
            "CONVERSION_CURRENCY": "EUR",
            "STORE_DATA": '{"store_code": "store_de_001"}',
            "PURCHASE_CONTENTS": '[{"id": "prod_001", "quantity": 2, "price": 50.0, "brand": "BrandA"}]',  # noqa: E501
        },
        {
            # Invalid: timestamp too old (>62 days)
            "ORDER_ID": "order_002",
            "CONVERSION_TIME": old_timestamp,
            "EMAIL": "test2@example.com",
            "MOBILE_PHONE_NUMBER": "+0987654321",
            "FIRST_NAME": "Jane",
            "LAST_NAME": "Smith",
            "COUNTRY": "DE",
            "CONVERSION_VALUE": 200.0,
            "CONVERSION_CURRENCY": "EUR",
            "STORE_DATA": '{"store_code": "store_de_002"}',
            "PURCHASE_CONTENTS": '[{"id": "prod_002", "quantity": 1, "price": 200.0, "brand": "BrandB"}]',  # noqa: E501
        },
        {
            # Invalid: timestamp too old (>62 days)
            "ORDER_ID": "order_003",
            "CONVERSION_TIME": old_timestamp,
            "EMAIL": None,
            "MOBILE_PHONE_NUMBER": None,
            "FIRST_NAME": "Bob",
            "LAST_NAME": "Brown",
            "COUNTRY": "DE",
            "CONVERSION_VALUE": 150.0,
            "CONVERSION_CURRENCY": "EUR",
            "STORE_DATA": '{"store_code": "store_de_003"}',
            "PURCHASE_CONTENTS": '[{"id": "prod_003", "quantity": 1, "price": 150.0, "brand": "BrandC"}]',  # noqa: E501
        },
    ]


@pytest.mark.unit
class TestFetchOrdersFromSnowflake:
    """Test fetch_orders_from_snowflake task."""

    def test_fetch_orders_with_cursor(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test fetching orders with existing cursor."""
        # Mock SnowflakeConnector
        mock_connector = MagicMock()
        mock_connector.fetch_all.return_value = [
            {
                "ORDER_ID": "order_001",
                "CONVERSION_TIME": datetime(2024, 1, 20, 10, 0, 0, tzinfo=UTC),
                "EMAIL": "test@example.com",
                "MOBILE_PHONE_NUMBER": "+1234567890",
                "FIRST_NAME": "John",
                "LAST_NAME": "Doe",
                "COUNTRY": "US",
                "CONVERSION_VALUE": 100.0,
                "CONVERSION_CURRENCY": "USD",
                "STORE_DATA": '{"store_code": "store_123"}',
                "PURCHASE_CONTENTS": '[{"id": "product_1", "quantity": 1, "price": 100.0, "brand": "TestBrand"}]',  # noqa: E501
            },
        ]

        cursor_value = datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC)
        # Override fetch_batch_size for this test
        meta_store_config.snowflake_source.fetch_batch_size = 5000

        # Call task using .fn() to bypass Prefect runtime
        result = fetch_orders_from_snowflake.fn(
            snowflake_connector=mock_connector,
            config=meta_store_config,
            cursor_value=cursor_value,
        )

        # Verify fetch_all was called with correct parameters
        mock_connector.fetch_all.assert_called_once()
        call_args = mock_connector.fetch_all.call_args
        query = call_args[0][0]

        # Verify query contains cursor condition
        assert "CONVERSION_TIME >" in query
        assert str(cursor_value) in query or cursor_value.isoformat() in query
        assert f"LIMIT {meta_store_config.snowflake_source.fetch_batch_size}" in query
        assert "ORDER BY CONVERSION_TIME" in query
        # Verify new columns are in the query
        assert "STORE_DATA" in query
        assert "PURCHASE_CONTENTS" in query

        # Verify result
        assert len(result) == 1
        assert result[0]["ORDER_ID"] == "order_001"

    def test_fetch_orders_without_cursor(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test fetching orders without cursor (initial run)."""
        # Mock SnowflakeConnector
        mock_connector = MagicMock()
        mock_connector.fetch_all.return_value = [
            {
                "ORDER_ID": "order_001",
                "CONVERSION_TIME": datetime(2024, 1, 20, 10, 0, 0, tzinfo=UTC),
                "EMAIL": "test@example.com",
                "MOBILE_PHONE_NUMBER": "+1234567890",
                "FIRST_NAME": "John",
                "LAST_NAME": "Doe",
                "COUNTRY": "US",
                "CONVERSION_VALUE": 100.0,
                "CONVERSION_CURRENCY": "USD",
                "STORE_DATA": '{"store_code": "store_123"}',
                "PURCHASE_CONTENTS": '[{"id": "product_1", "quantity": 1, "price": 100.0, "brand": "TestBrand"}]',  # noqa: E501
            },
        ]

        # Override fetch_batch_size for this test
        meta_store_config.snowflake_source.fetch_batch_size = 10000

        # Call task using .fn() to bypass Prefect runtime
        result = fetch_orders_from_snowflake.fn(
            snowflake_connector=mock_connector,
            config=meta_store_config,
            cursor_value=None,
        )

        # Verify fetch_all was called with correct parameters
        mock_connector.fetch_all.assert_called_once()
        call_args = mock_connector.fetch_all.call_args
        query = call_args[0][0]

        # Verify query uses start_date
        assert "CONVERSION_TIME >=" in query
        assert (
            str(meta_store_config.start_date) in query
            or meta_store_config.start_date.isoformat() in query
        )
        assert f"LIMIT {meta_store_config.snowflake_source.fetch_batch_size}" in query
        # Verify new columns are in the query
        assert "STORE_DATA" in query
        assert "PURCHASE_CONTENTS" in query

        # Verify result
        assert len(result) == 1
        assert result[0]["ORDER_ID"] == "order_001"


@pytest.mark.unit
class TestTransformToEvents:
    """Test transform_to_events task."""

    def test_transform_all_valid(
        self,
        sample_snowflake_rows: list[dict],
    ) -> None:
        """Test transforming all valid rows to events."""
        # Call task using .fn()
        events, metrics = transform_to_events.fn(
            rows=sample_snowflake_rows,
        )

        # Verify all rows converted to events
        assert len(events) == 2
        assert metrics.events_processed == 2
        assert metrics.invalid_events == 0

        # Verify event structure
        event = events[0]
        assert event.event_name == "Purchase"
        assert event.action_source == "physical_store"
        assert event.event_id == "order_001"
        assert event.user_data.em == ["test@example.com"]
        assert event.user_data.ph == ["+1234567890"]
        assert event.user_data.fn == "John"
        assert event.user_data.ln == "Doe"
        # Country is hashed to SHA256 by UserData validator
        assert (
            event.user_data.country
            == "959a45d44e6fcf58361ed004681556fe50129f2109e817dec098c00c9e5d2578"
        )
        assert event.custom_data.value == 100.0
        assert event.custom_data.currency == "EUR"
        assert event.custom_data.order_id == "order_001"

    def test_transform_with_invalid(
        self,
        sample_snowflake_rows_with_invalid: list[dict],
    ) -> None:
        """Test transforming rows with some invalid data."""
        # Call task using .fn()
        events, metrics = transform_to_events.fn(
            rows=sample_snowflake_rows_with_invalid,
        )

        # Verify only valid rows converted
        assert len(events) == 1  # Only first row is valid
        assert metrics.events_processed == 3  # All rows processed
        assert metrics.invalid_events == 2  # Two invalid

        # Verify valid event
        assert events[0].event_id == "order_001"

    def test_transform_empty_rows(
        self,
    ) -> None:
        """Test transforming empty row list."""
        events, metrics = transform_to_events.fn(
            rows=[],
        )

        assert len(events) == 0
        assert metrics.events_processed == 0
        assert metrics.invalid_events == 0


@pytest.mark.unit
class TestSendEventsBatch:
    """Test send_events_batch task."""

    def test_send_single_batch(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test sending events in single batch (<1000 events)."""
        # Create sample events
        recent_timestamp = int(time.time()) - 3600
        events = [
            MetaEvent(
                event_name="Purchase",
                event_time=recent_timestamp,
                event_id=f"order_{i}",
                user_data=UserData(em=[f"test{i}@example.com"]),
                custom_data=CustomData(value=100.0, currency="EUR"),
            )
            for i in range(500)
        ]

        # Mock API client
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)
        mock_api_client.send_events.return_value = {
            "events_received": 500,
            "events_dropped": 0,
        }

        # Call task using .fn()
        total_sent = send_events_batch.fn(
            events=events,
            api_client=mock_api_client,
            config=meta_store_config,
        )

        # Verify single API call
        assert mock_api_client.send_events.call_count == 1
        assert total_sent == 500

        # Verify batch structure
        call_args = mock_api_client.send_events.call_args[0][0]
        assert isinstance(call_args, MetaEventBatch)
        assert len(call_args.data) == 500

    def test_send_multiple_batches(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test sending events in multiple batches (>1000 events)."""
        # Create 2500 events (should split into 3 batches: 1000, 1000, 500)
        recent_timestamp = int(time.time()) - 3600
        events = [
            MetaEvent(
                event_name="Purchase",
                event_time=recent_timestamp,
                event_id=f"order_{i}",
                user_data=UserData(em=[f"test{i}@example.com"]),
                custom_data=CustomData(value=100.0, currency="EUR"),
            )
            for i in range(2500)
        ]

        # Mock API client - return without events_received to use batch length as fallback  # noqa: E501
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)
        mock_api_client.send_events.return_value = {}  # triggers len(batch_events) fallback  # noqa: E501

        # Call task using .fn()
        total_sent = send_events_batch.fn(
            events=events,
            api_client=mock_api_client,
            config=meta_store_config,
        )

        # Verify three API calls (1000, 1000, 500)
        assert mock_api_client.send_events.call_count == 3
        assert total_sent == 2500

        # Verify batch sizes
        calls = mock_api_client.send_events.call_args_list
        assert len(calls[0][0][0].data) == 1000
        assert len(calls[1][0][0].data) == 1000
        assert len(calls[2][0][0].data) == 500

    def test_send_empty_events(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test sending empty event list."""
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)

        total_sent = send_events_batch.fn(
            events=[],
            api_client=mock_api_client,
            config=meta_store_config,
        )

        # Verify no API calls
        assert mock_api_client.send_events.call_count == 0
        assert total_sent == 0


@pytest.mark.unit
class TestCreateRunArtifact:
    """Test create_run_artifact task."""

    @patch("main.create_table_artifact")
    def test_create_artifact_success(
        self,
        mock_create_artifact: MagicMock,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test creating artifact with metrics."""
        metrics = RunMetrics()
        metrics.increment_events_processed(100)
        metrics.increment_events_sent(95)
        metrics.increment_api_calls(1)
        metrics.increment_batches(1)

        # Call task using .fn()
        create_run_artifact.fn(
            metrics=metrics,
            config=meta_store_config,
            status="SUCCESS",
        )

        # Verify artifact created
        mock_create_artifact.assert_called_once()
        call_kwargs = mock_create_artifact.call_args[1]

        assert call_kwargs["key"] == "meta-store-sales-de-summary"
        assert "events_processed" in str(call_kwargs["table"])
        assert "100" in str(call_kwargs["table"])
        assert "SUCCESS" in call_kwargs["description"]

    @patch("main.create_table_artifact")
    def test_create_artifact_failed(
        self,
        mock_create_artifact: MagicMock,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test creating artifact with failure status."""
        metrics = RunMetrics()

        create_run_artifact.fn(
            metrics=metrics,
            config=meta_store_config,
            status="FAILED",
        )

        # Verify artifact created with FAILED status
        mock_create_artifact.assert_called_once()
        call_kwargs = mock_create_artifact.call_args[1]
        assert "FAILED" in call_kwargs["description"]


@pytest.mark.unit
class TestSendStoreSalesToMetaFlow:
    """Test send_store_sales_to_meta main flow."""

    def test_flow_success(
        self,
        meta_store_config: MetaStoreConfig,
        sample_snowflake_rows: list[dict],
    ) -> None:
        """Test successful flow execution."""
        # Mock SnowflakeConnector
        mock_snowflake_connector = MagicMock()
        mock_snowflake_connector.fetch_all.return_value = sample_snowflake_rows
        mock_snowflake_connector.execute.return_value = None

        # Mock StateManager
        mock_state_manager = MagicMock(spec=StateManager)
        mock_state_manager.load_cursor.return_value = None

        # Mock MetaConversionsAPIClient
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)
        mock_api_client.send_events.return_value = {
            "events_received": 2,
            "events_dropped": 0,
        }

        # Helper to create metrics
        def create_metrics(count: int) -> RunMetrics:
            m = RunMetrics()
            m.increment_events_processed(count)
            return m

        with (
            patch(
                "prefect_snowflake.SnowflakeConnector.load",
                return_value=mock_snowflake_connector,
            ),
            patch(
                "main.StateManager",
                return_value=mock_state_manager,
            ),
            patch(
                "main.MetaConversionsAPIClient",
                return_value=mock_api_client,
            ),
            patch(
                "main.fetch_orders_from_snowflake",
                side_effect=lambda **_: sample_snowflake_rows,
            ),
            patch(
                "main.transform_to_events",
                side_effect=lambda rows: (
                    [
                        MetaEvent(
                            event_name="Purchase",
                            event_time=int(
                                row["CONVERSION_TIME"].timestamp(),
                            ),
                            event_id=row["ORDER_ID"],
                            user_data=UserData(
                                em=[row["EMAIL"]],
                                ph=[row["MOBILE_PHONE_NUMBER"]],
                                country="de",
                            ),
                            custom_data=CustomData(
                                value=row["CONVERSION_VALUE"],
                                currency=row["CONVERSION_CURRENCY"],
                            ),
                        )
                        for row in rows
                    ],
                    create_metrics(len(rows)),
                ),
            ),
            patch("main.send_events_batch", return_value=len(sample_snowflake_rows)),
            patch("main.create_run_artifact"),
        ):
            send_store_sales_to_meta.fn(config=meta_store_config)

        # Verify state manager cursor operations
        mock_state_manager.load_cursor.assert_called_once()
        mock_state_manager.save_cursor.assert_called_once()

    def test_flow_no_orders(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test flow with no orders to process."""
        # Mock SnowflakeConnector returning empty result
        mock_snowflake_connector = MagicMock()
        mock_snowflake_connector.fetch_all.return_value = []
        mock_snowflake_connector.execute.return_value = None

        # Mock StateManager
        mock_state_manager = MagicMock(spec=StateManager)
        mock_state_manager.load_cursor.return_value = None

        # Mock MetaConversionsAPIClient
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)

        with (
            patch(
                "prefect_snowflake.SnowflakeConnector.load",
                return_value=mock_snowflake_connector,
            ),
            patch(
                "main.StateManager",
                return_value=mock_state_manager,
            ),
            patch(
                "main.MetaConversionsAPIClient",
                return_value=mock_api_client,
            ),
            patch("main.fetch_orders_from_snowflake", return_value=[]),
            patch("main.create_run_artifact"),
        ):
            send_store_sales_to_meta.fn(config=meta_store_config)

        # Verify no API calls when no orders
        mock_api_client._load_credentials.assert_called_once()  # noqa: SLF001
        mock_state_manager.save_cursor.assert_not_called()

    def test_flow_error_handling(
        self,
        meta_store_config: MetaStoreConfig,
    ) -> None:
        """Test flow error handling and artifact creation."""
        # Mock SnowflakeConnector that raises error
        mock_snowflake_connector = MagicMock()
        mock_snowflake_connector.fetch_all.side_effect = Exception("Database error")
        mock_snowflake_connector.execute.return_value = None

        # Mock StateManager
        mock_state_manager = MagicMock(spec=StateManager)
        mock_state_manager.load_cursor.return_value = None

        # Mock MetaConversionsAPIClient
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)

        with (
            patch(
                "prefect_snowflake.SnowflakeConnector.load",
                return_value=mock_snowflake_connector,
            ),
            patch(
                "main.StateManager",
                return_value=mock_state_manager,
            ),
            patch(
                "main.MetaConversionsAPIClient",
                return_value=mock_api_client,
            ),
            patch(
                "main.fetch_orders_from_snowflake",
                side_effect=Exception("Database error"),
            ),
            patch(
                "main.create_run_artifact",
            ) as mock_artifact,
        ):
            # Call flow and expect exception
            with pytest.raises(Exception, match="Database error"):
                send_store_sales_to_meta.fn(config=meta_store_config)

            # Verify artifact created with FAILED status
            mock_artifact.assert_called_once()
            call_kwargs = mock_artifact.call_args[1]
            assert call_kwargs["status"] == "FAILED"

    def test_flow_no_start_date_without_cursor(
        self,
    ) -> None:
        """Test flow raises error when no start_date and no cursor."""
        # Create config without start_date (provide last_cursor to pass validator)
        config = MetaStoreConfig(
            country="DE",
            meta_api=MetaApiConfig(
                credentials_block_name="test-meta-credentials",
            ),
            snowflake_source=SnowflakeSourceConfig(
                connector_block_name="test-snowflake-source",
                database="STG_DEV",
                table_schema="META_STORE_SALES",
                table="STORE_SALES",
            ),
            snowflake_state=SnowflakeStateConfig(
                connector_block_name="test-snowflake-state",
            ),
            last_cursor=datetime(2024, 1, 1, tzinfo=UTC),
        )
        # Remove start_date and last_cursor to trigger the error path in the flow
        config.start_date = None
        config.last_cursor = None

        # Mock StateManager returning None cursor
        mock_state_manager = MagicMock(spec=StateManager)
        mock_state_manager.load_cursor.return_value = None

        mock_snowflake_connector = MagicMock()
        mock_api_client = MagicMock(spec=MetaConversionsAPIClient)

        with (  # noqa: SIM117
            patch(
                "prefect_snowflake.SnowflakeConnector.load",
                return_value=mock_snowflake_connector,
            ),
            patch(
                "main.StateManager",
                return_value=mock_state_manager,
            ),
            patch(
                "main.MetaConversionsAPIClient",
                return_value=mock_api_client,
            ),
            patch("main.create_run_artifact"),
        ):
            # Call flow and expect ValueError
            with pytest.raises(ValueError, match="start_date"):
                send_store_sales_to_meta.fn(config=config)
