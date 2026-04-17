"""Unit tests for the ASB Online Couponing flow in main.py."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from main import copy_asb_online_couponing_to_snowflake

from prefect.logging import disable_run_logger

MOCK_PIPELINES_DIR = "/unit-test/dlt"


@pytest.mark.unit
class TestCopyAsbOnlineCouponingToSnowflake:
    """Tests for flow-level cleanup gating in copy_asb_online_couponing_to_snowflake."""

    def test_flow_calls_cleanup_pipeline_when_integration_test_mode_enabled(
        self,
        connector_config,
    ) -> None:
        """Cleanup runs when integration_test_mode is enabled."""
        connector_config.integration_test_mode = True
        pipeline = MagicMock()
        load_info = MagicMock(name="load_info")

        with (
            disable_run_logger(),
            patch.object(
                connector_config.snowflake_config,
                "set_snowflake_credentials",
            ) as mock_set_credentials,
            patch("main.get_dlt_pipelines_dir", return_value=MOCK_PIPELINES_DIR),
            patch("main.dlt.pipeline", return_value=pipeline),
            patch(
                "main.receive_and_load_messages",
                return_value=load_info,
            ) as mock_receive_and_load_messages,
            patch("main.cleanup_pipeline") as mock_cleanup_pipeline,
        ):
            result = copy_asb_online_couponing_to_snowflake.fn(connector_config)

        assert result is load_info
        mock_set_credentials.assert_called_once_with()
        mock_receive_and_load_messages.assert_called_once_with(
            pipeline,
            connector_config,
        )
        mock_cleanup_pipeline.assert_called_once_with(pipeline, delete_staging=True)

    def test_flow_skips_cleanup_pipeline_when_integration_test_mode_disabled(
        self,
        connector_config,
    ) -> None:
        """Cleanup does not run when integration_test_mode is disabled."""
        connector_config.integration_test_mode = False
        pipeline = MagicMock()
        load_info = MagicMock(name="load_info")

        with (
            disable_run_logger(),
            patch.object(
                connector_config.snowflake_config,
                "set_snowflake_credentials",
            ) as mock_set_credentials,
            patch("main.get_dlt_pipelines_dir", return_value=MOCK_PIPELINES_DIR),
            patch("main.dlt.pipeline", return_value=pipeline),
            patch(
                "main.receive_and_load_messages",
                return_value=load_info,
            ) as mock_receive_and_load_messages,
            patch("main.cleanup_pipeline") as mock_cleanup_pipeline,
        ):
            result = copy_asb_online_couponing_to_snowflake.fn(connector_config)

        assert result is load_info
        mock_set_credentials.assert_called_once_with()
        mock_receive_and_load_messages.assert_called_once_with(
            pipeline,
            connector_config,
        )
        mock_cleanup_pipeline.assert_not_called()

    def test_flow_returns_load_info_after_cleanup_check(
        self,
        connector_config,
    ) -> None:
        """Flow returns the original LoadInfo after cleanup gating logic executes."""
        connector_config.integration_test_mode = True
        pipeline = MagicMock()
        load_info = MagicMock(name="load_info")

        with (
            disable_run_logger(),
            patch.object(
                connector_config.snowflake_config,
                "set_snowflake_credentials",
            ),
            patch("main.get_dlt_pipelines_dir", return_value=MOCK_PIPELINES_DIR),
            patch("main.dlt.pipeline", return_value=pipeline),
            patch("main.receive_and_load_messages", return_value=load_info),
            patch("main.cleanup_pipeline") as mock_cleanup_pipeline,
        ):
            result = copy_asb_online_couponing_to_snowflake.fn(connector_config)

        mock_cleanup_pipeline.assert_called_once_with(pipeline, delete_staging=True)
        assert result is load_info
