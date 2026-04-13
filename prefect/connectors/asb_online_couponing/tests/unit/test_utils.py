"""Unit tests for ASB Online Couponing utility helpers."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from utils import cleanup_pipeline

from prefect.logging import disable_run_logger


@pytest.mark.unit
class TestCleanupPipeline:
    """Tests for the cleanup_pipeline helper."""

    def test_uses_sql_client_to_drop_schema(self) -> None:
        """Cleanup drops schema via sql_client and never calls pipeline.drop."""
        pipeline = MagicMock()
        client_context = pipeline.sql_client.return_value
        client = client_context.__enter__.return_value
        client.database_name = "TEST_DB"
        client.dataset_name = "TEST_SCHEMA"

        query_context = client.execute_query.return_value
        query_context.__enter__.return_value.fetchone.return_value = None

        with disable_run_logger():
            cleanup_pipeline(pipeline)

        pipeline.sql_client.assert_called_once_with()
        client.execute_query.assert_called_once_with(
            "DROP SCHEMA IF EXISTS TEST_DB.TEST_SCHEMA",
        )
        pipeline.drop.assert_not_called()

    def test_propagates_sql_cleanup_errors(self) -> None:
        """Cleanup errors from sql execution are not swallowed."""
        pipeline = MagicMock()
        client_context = pipeline.sql_client.return_value
        client = client_context.__enter__.return_value
        client.database_name = "TEST_DB"
        client.dataset_name = "TEST_SCHEMA"
        client.execute_query.side_effect = RuntimeError("cleanup failed")

        with (
            disable_run_logger(),
            pytest.raises(RuntimeError, match="cleanup failed"),
        ):
            cleanup_pipeline(pipeline)

        pipeline.drop.assert_not_called()
