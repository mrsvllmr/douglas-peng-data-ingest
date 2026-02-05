"""Unit tests for Google Ads Store Sales flow run state management."""

from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from config import StateTrackingConfig
from state import FlowRunState


@pytest.fixture
def base_state() -> FlowRunState:
    """Provide a minimal FlowRunState for testing."""
    return FlowRunState(country_code="DE", client_id="123456789")


@pytest.mark.unit
class TestFlowRunStateInit:
    """Tests for FlowRunState initialization and default values."""

    def test_required_fields(self) -> None:
        state = FlowRunState(country_code="DE", client_id="123456789")
        assert state.country_code == "DE"
        assert state.client_id == "123456789"

    def test_default_status_is_pending(self, base_state: FlowRunState) -> None:
        assert base_state.status == "pending"

    def test_default_uploaded_count_is_zero(self, base_state: FlowRunState) -> None:
        assert base_state.uploaded_count == 0

    def test_default_failed_count_is_zero(self, base_state: FlowRunState) -> None:
        assert base_state.failed_count == 0

    def test_default_invalid_count_is_zero(self, base_state: FlowRunState) -> None:
        assert base_state.invalid_count == 0

    def test_default_transactions_fetched_is_zero(
        self,
        base_state: FlowRunState,
    ) -> None:
        assert base_state.transactions_fetched == 0

    def test_default_previous_cursor_is_none(self, base_state: FlowRunState) -> None:
        assert base_state.previous_cursor is None

    def test_default_new_cursor_is_none(self, base_state: FlowRunState) -> None:
        assert base_state.new_cursor is None


@pytest.mark.unit
class TestFlowRunStateMarkCompleted:
    """Tests for mark_completed() method."""

    def test_mark_completed_success_sets_status(
        self,
        base_state: FlowRunState,
    ) -> None:
        base_state.mark_completed("success")
        assert base_state.status == "success"

    def test_mark_completed_partial_failure_sets_status(
        self,
        base_state: FlowRunState,
    ) -> None:
        base_state.mark_completed("partial_failure")
        assert base_state.status == "partial_failure"

    def test_mark_completed_sets_finished_at(
        self,
        base_state: FlowRunState,
    ) -> None:
        assert base_state.finished_at is None
        base_state.mark_completed("success")
        assert base_state.finished_at is not None

    def test_mark_completed_failed_sets_status(
        self,
        base_state: FlowRunState,
    ) -> None:
        base_state.mark_completed("failed")
        assert base_state.status == "failed"


@pytest.mark.unit
class TestFlowRunStateSQLGeneration:
    """Tests for SQL query generation methods."""

    def test_read_query_contains_country_code(
        self,
        base_state: FlowRunState,
    ) -> None:
        config = StateTrackingConfig()
        query = FlowRunState._get_read_query(config, "google_ads_store_sales_DE")
        assert "google_ads_store_sales_DE" in query

    def test_read_query_contains_cursor_field(
        self,
        base_state: FlowRunState,
    ) -> None:
        config = StateTrackingConfig()
        query = FlowRunState._get_read_query(config, "google_ads_store_sales_DE")
        assert "new_cursor" in query

    def test_write_query_contains_insert_into(
        self,
        base_state: FlowRunState,
    ) -> None:
        base_state.mark_completed("success")
        config = StateTrackingConfig()
        query = base_state._get_write_query(config, "google_ads_store_sales_DE")
        assert "INSERT INTO" in query

    def test_write_query_contains_state_values(
        self,
        base_state: FlowRunState,
    ) -> None:
        base_state.mark_completed("success")
        config = StateTrackingConfig()
        query = base_state._get_write_query(config, "google_ads_store_sales_DE")
        assert "success" in query
        assert "DE" in query

    def test_create_table_query_contains_create_table_if_not_exists(self) -> None:
        config = StateTrackingConfig()
        query = FlowRunState._get_create_table_query(config)
        assert "CREATE TABLE IF NOT EXISTS" in query

    def test_create_table_query_contains_table_name(self) -> None:
        config = StateTrackingConfig(table_name="MY_STATE_TABLE")
        query = FlowRunState._get_create_table_query(config)
        assert "MY_STATE_TABLE" in query


@pytest.mark.unit
class TestFlowRunStateLoadFromSnowflake:
    """Tests for load_from_snowflake() classmethod."""

    def test_loads_previous_cursor_from_snowflake(self) -> None:
        cursor_value = datetime(2025, 1, 1, tzinfo=UTC)
        mock_connector = MagicMock()
        mock_connector.fetch_one.return_value = (cursor_value,)

        state = FlowRunState.load_from_snowflake(
            state_config=StateTrackingConfig(),
            snowflake_connector=mock_connector,
            country_code="DE",
            client_id="123456789",
        )

        assert state.previous_cursor == cursor_value
        assert state.country_code == "DE"
        assert state.client_id == "123456789"

    def test_returns_state_with_none_cursor_when_no_previous_record(self) -> None:
        mock_connector = MagicMock()
        mock_connector.fetch_one.return_value = None

        state = FlowRunState.load_from_snowflake(
            state_config=StateTrackingConfig(),
            snowflake_connector=mock_connector,
            country_code="FR",
            client_id="987654321",
        )

        assert state.previous_cursor is None
        assert state.country_code == "FR"

    def test_returns_none_cursor_when_state_config_is_none(self) -> None:
        mock_connector = MagicMock()

        state = FlowRunState.load_from_snowflake(
            state_config=None,
            snowflake_connector=mock_connector,
            country_code="NL",
            client_id="111222333",
        )

        assert state.previous_cursor is None
        mock_connector.fetch_one.assert_not_called()


@pytest.mark.unit
class TestFlowRunStateSaveToSnowflake:
    """Tests for save_to_snowflake() method."""

    def test_skips_save_when_validate_only_true(self) -> None:
        state = FlowRunState(
            country_code="DE",
            client_id="123456789",
            validate_only=True,
        )
        state.mark_completed("success")
        mock_connector = MagicMock()

        state.save_to_snowflake(StateTrackingConfig(), mock_connector)

        mock_connector.execute.assert_not_called()

    def test_skips_save_when_state_config_is_none(self) -> None:
        state = FlowRunState(country_code="DE", client_id="123456789")
        state.mark_completed("success")
        mock_connector = MagicMock()

        state.save_to_snowflake(None, mock_connector)

        mock_connector.execute.assert_not_called()

    def test_executes_insert_when_valid_config(self) -> None:
        state = FlowRunState(country_code="DE", client_id="123456789")
        state.mark_completed("success")
        mock_connector = MagicMock()

        state.save_to_snowflake(StateTrackingConfig(), mock_connector)

        mock_connector.execute.assert_called_once()


@pytest.mark.unit
class TestFlowRunStateResultDict:
    """Tests for to_result_dict() and to_artifact_description()."""

    def test_to_result_dict_contains_expected_keys(
        self,
        base_state: FlowRunState,
    ) -> None:
        result = base_state.to_result_dict()
        assert "status" in result
        assert "country_code" in result
        assert "client_id" in result
        assert "transactions_fetched" in result
        assert "uploaded_count" in result
        assert "failed_count" in result

    def test_to_result_dict_reflects_current_state(
        self,
        base_state: FlowRunState,
    ) -> None:
        base_state.uploaded_count = 50
        base_state.mark_completed("success")
        result = base_state.to_result_dict()
        assert result["status"] == "success"
        assert result["uploaded_count"] == 50

    def test_to_artifact_description_contains_country_code(
        self,
        base_state: FlowRunState,
    ) -> None:
        description = base_state.to_artifact_description()
        assert "DE" in description

    def test_to_artifact_description_contains_client_id(
        self,
        base_state: FlowRunState,
    ) -> None:
        description = base_state.to_artifact_description()
        assert "123456789" in description
