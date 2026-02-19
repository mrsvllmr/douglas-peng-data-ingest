"""Unit tests for state management module.

Tests cover:
- RunMetrics: Tracking connector run metrics
- ConnectorState: State representation
- StateManager: State persistence in Snowflake
"""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from config import SnowflakeStateConfig
from state import (
    ConnectorState,
    RunMetrics,
    StateManager,
)


class TestRunMetrics:
    """Test suite for RunMetrics class."""

    @pytest.mark.unit
    def test_run_metrics_initialization(self) -> None:
        """Test that RunMetrics initializes with zero values."""
        metrics = RunMetrics()

        assert metrics.events_processed == 0
        assert metrics.events_sent == 0
        assert metrics.api_calls_made == 0
        assert metrics.batches_processed == 0

    @pytest.mark.unit
    def test_run_metrics_increment(self) -> None:
        """Test incrementing metrics."""
        metrics = RunMetrics()

        # Increment events processed
        metrics.increment_events_processed(10)
        assert metrics.events_processed == 10

        metrics.increment_events_processed(5)
        assert metrics.events_processed == 15

        # Increment events sent
        metrics.increment_events_sent(8)
        assert metrics.events_sent == 8

        metrics.increment_events_sent(2)
        assert metrics.events_sent == 10

        # Increment API calls
        metrics.increment_api_calls()
        assert metrics.api_calls_made == 1

        metrics.increment_api_calls()
        assert metrics.api_calls_made == 2

        # Increment batches
        metrics.increment_batches()
        assert metrics.batches_processed == 1

        metrics.increment_batches()
        assert metrics.batches_processed == 2

    @pytest.mark.unit
    def test_run_metrics_to_dict(self) -> None:
        """Test conversion to dict for artifacts."""
        metrics = RunMetrics()
        metrics.increment_events_processed(100)
        metrics.increment_events_sent(95)
        metrics.increment_api_calls()
        metrics.increment_batches()

        result = metrics.to_dict()

        assert isinstance(result, dict)
        assert result["events_processed"] == 100
        assert result["events_sent"] == 95
        assert result["api_calls_made"] == 1
        assert result["batches_processed"] == 1


class TestConnectorState:
    """Test suite for ConnectorState class."""

    @pytest.mark.unit
    def test_connector_state_initialization(self) -> None:
        """Test creating state with country and cursor."""
        cursor = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
        state = ConnectorState(country="DE", cursor_timestamp=cursor)

        assert state.country == "DE"
        assert state.cursor_timestamp == cursor

    @pytest.mark.unit
    def test_connector_state_no_cursor(self) -> None:
        """Test state with no cursor (initial run)."""
        state = ConnectorState(country="FR")

        assert state.country == "FR"
        assert state.cursor_timestamp is None

    @pytest.mark.unit
    def test_connector_state_serialization(self) -> None:
        """Test to_dict() method."""
        cursor = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
        state = ConnectorState(country="NL", cursor_timestamp=cursor)

        result = state.to_dict()

        assert isinstance(result, dict)
        assert result["country"] == "NL"
        assert result["cursor_timestamp"] == cursor.isoformat()

    @pytest.mark.unit
    def test_connector_state_serialization_no_cursor(self) -> None:
        """Test to_dict() method with no cursor."""
        state = ConnectorState(country="ES")

        result = state.to_dict()

        assert isinstance(result, dict)
        assert result["country"] == "ES"
        assert result["cursor_timestamp"] is None


class TestStateManager:
    """Test suite for StateManager class."""

    @pytest.fixture
    def state_config(self) -> SnowflakeStateConfig:
        """Create test state configuration."""
        return SnowflakeStateConfig(
            connector_block_name="test-snowflake-state",
            database="TEST_DB",
            table_schema="TEST_SCHEMA",
            table="TEST_STATE",
        )

    @pytest.fixture
    def state_manager(self, state_config: SnowflakeStateConfig) -> StateManager:
        """Create test StateManager instance."""
        return StateManager(country="DE", state_config=state_config)

    @pytest.mark.unit
    def test_state_manager_init(
        self,
        state_manager: StateManager,
        state_config: SnowflakeStateConfig,
    ) -> None:
        """Test initialization with config."""
        assert state_manager.country == "DE"
        assert state_manager.state_config == state_config
        assert isinstance(state_manager.metrics, RunMetrics)

    @pytest.mark.unit
    def test_ensure_state_table_exists(
        self,
        state_manager: StateManager,
        mocker: MagicMock,
    ) -> None:
        """Test that state table is created with append-only schema."""
        # Arrange
        mock_connector = MagicMock()

        # Mock the logger to avoid Prefect context requirement
        mock_logger = MagicMock()
        mocker.patch.object(state_manager, "_logger", mock_logger)

        # Act
        state_manager._ensure_state_table_exists(mock_connector)  # noqa: SLF001

        # Assert
        # Verify execute was called once
        mock_connector.execute.assert_called_once()

        # Verify the query structure for append-only pattern
        call_args = mock_connector.execute.call_args
        query = call_args[0][0]

        assert "CREATE TABLE IF NOT EXISTS" in query
        assert "TEST_DB.TEST_SCHEMA.TEST_STATE" in query
        assert "country VARCHAR(10) NOT NULL" in query
        assert "cursor_timestamp TIMESTAMP_NTZ NOT NULL" in query
        assert "inserted_at TIMESTAMP_NTZ NOT NULL" in query
        # No PRIMARY KEY for append-only pattern
        assert "PRIMARY KEY" not in query

        # Verify logger was called
        mock_logger.debug.assert_called_once()

    @pytest.mark.unit
    def test_load_cursor_exists(
        self,
        state_manager: StateManager,
    ) -> None:
        """Test loading cursor when it exists in Snowflake (gets latest)."""
        expected_cursor = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        # Mock SnowflakeConnector
        mock_connector = MagicMock()
        mock_connector.fetch_one.return_value = (expected_cursor,)

        # Mock the load method to return the mock connector
        with patch(
            "prefect_snowflake.SnowflakeConnector.load",
            return_value=mock_connector,
        ):
            cursor = state_manager.load_cursor()

        assert cursor == expected_cursor
        mock_connector.fetch_one.assert_called_once()

        # Verify query structure (should order by inserted_at and limit to 1)
        call_args = mock_connector.fetch_one.call_args
        query = call_args[0][0]
        assert "SELECT cursor_timestamp" in query
        assert "TEST_DB.TEST_SCHEMA.TEST_STATE" in query
        assert "WHERE country = %(country)s" in query
        assert "ORDER BY inserted_at DESC" in query
        assert "LIMIT 1" in query

        # Verify only country is parameterized
        params = call_args[1]["parameters"]
        assert params == {"country": "DE"}

    @pytest.mark.unit
    def test_load_cursor_not_exists(
        self,
        state_manager: StateManager,
    ) -> None:
        """Test loading cursor when no state exists for country."""
        # Mock SnowflakeConnector
        mock_connector = MagicMock()
        mock_connector.fetch_one.return_value = None

        # Mock the load method to return the mock connector
        with patch(
            "prefect_snowflake.SnowflakeConnector.load",
            return_value=mock_connector,
        ):
            cursor = state_manager.load_cursor()

        assert cursor is None
        mock_connector.fetch_one.assert_called_once()

    @pytest.mark.unit
    def test_save_cursor(
        self,
        state_manager: StateManager,
    ) -> None:
        """Test saving cursor to Snowflake (inserts new record)."""
        cursor_to_save = datetime(2024, 1, 2, 14, 30, 0, tzinfo=UTC)

        # Mock SnowflakeConnector
        mock_connector = MagicMock()

        # Mock the load method to return the mock connector
        with patch(
            "prefect_snowflake.SnowflakeConnector.load",
            return_value=mock_connector,
        ):
            state_manager.save_cursor(cursor_to_save)

        # Verify execute was called twice: once for ensure table, once for insert
        assert mock_connector.execute.call_count == 2

        # Verify the INSERT query structure
        insert_call_args = mock_connector.execute.call_args_list[1]
        query = insert_call_args[0][0]
        assert "INSERT INTO" in query
        assert "TEST_DB.TEST_SCHEMA.TEST_STATE" in query
        assert "(country, cursor_timestamp, inserted_at)" in query
        assert "VALUES" in query
        # Verify we're not using MERGE
        assert "MERGE" not in query

        # Verify parameters
        params = insert_call_args[1]["parameters"]
        assert params["country"] == "DE"
        assert params["cursor_timestamp"] == cursor_to_save

    @pytest.mark.unit
    def test_load_cursor_multiple_entries(
        self,
        state_manager: StateManager,
    ) -> None:
        """Test that load_cursor returns the latest entry when multiple exist."""
        latest_cursor = datetime(2024, 1, 5, 10, 0, 0, tzinfo=UTC)

        # Mock SnowflakeConnector to return the latest cursor
        mock_connector = MagicMock()
        mock_connector.fetch_one.return_value = (latest_cursor,)

        # Mock the load method to return the mock connector
        with patch(
            "prefect_snowflake.SnowflakeConnector.load",
            return_value=mock_connector,
        ):
            cursor = state_manager.load_cursor()

        # Should return latest cursor (query handles ordering)
        assert cursor == latest_cursor

        # Verify query includes ORDER BY inserted_at DESC and LIMIT 1
        call_args = mock_connector.fetch_one.call_args
        query = call_args[0][0]
        assert "ORDER BY inserted_at DESC" in query
        assert "LIMIT 1" in query
