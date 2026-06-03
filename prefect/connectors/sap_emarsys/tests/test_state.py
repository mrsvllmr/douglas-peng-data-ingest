"""Unit tests for BigQuery Emarsys state helpers."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from prefect.logging import disable_run_logger

from .conftest import load_connector_module

state_module = load_connector_module(
    "sap_emarsys_state",
    "state.py",
    prerequisite_modules=(("utils", "utils.py"),),
)

get_cursor_value_for_export = state_module.get_cursor_value_for_export

pytestmark = pytest.mark.unit


def test_get_cursor_value_for_export_from_state() -> None:
    pipeline = MagicMock()
    pipeline.state = {
        "sources": {
            "gcs_parquet_source": {
                "resources": {
                    "client_snapshots": {
                        "last_export_cursor": "2026-05-05 00:45:00",
                    },
                },
            },
        },
    }
    table = SimpleNamespace(
        table_name="client_snapshots",
        cursor_field="partitiontime",
        initial_value=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
        format_cursor_value=MagicMock(return_value="2026-05-01 00:00:00"),
    )

    with disable_run_logger():
        result = get_cursor_value_for_export(
            pipeline,
            table,
            refresh_mode=None,
        )

    assert result == "2026-05-05 00:45:00"
    table.format_cursor_value.assert_not_called()


@pytest.mark.parametrize(
    "refresh_mode",
    ["drop_data", "drop_resources", "drop_sources"],
)
def test_get_cursor_value_for_export_ignores_state_for_refresh_modes(
    refresh_mode: str,
) -> None:
    pipeline = MagicMock()
    pipeline.state = {
        "sources": {
            "gcs_parquet_source": {
                "resources": {
                    "client_snapshots": {
                        "last_export_cursor": "2026-05-05 00:45:00",
                    },
                },
            },
        },
    }
    initial_value = datetime(2026, 5, 1, 0, 0, tzinfo=UTC)
    table = SimpleNamespace(
        table_name="client_snapshots",
        cursor_field="partitiontime",
        initial_value=initial_value,
        end_value=None,
        format_cursor_value=MagicMock(return_value="2026-05-01 00:00:00"),
    )

    with disable_run_logger():
        result = get_cursor_value_for_export(
            pipeline,
            table,
            refresh_mode=refresh_mode,
        )

    assert result == "2026-05-01 00:00:00"
    table.format_cursor_value.assert_called_once_with(initial_value)


def test_get_cursor_value_for_export_initial_value() -> None:
    pipeline = MagicMock()
    pipeline.state = {}
    initial_value = datetime(2026, 5, 1, 0, 0, tzinfo=UTC)
    table = SimpleNamespace(
        table_name="client_snapshots",
        cursor_field="partitiontime",
        initial_value=initial_value,
        format_cursor_value=MagicMock(return_value="2026-05-01 00:00:00"),
    )

    with disable_run_logger():
        result = get_cursor_value_for_export(
            pipeline,
            table,
            refresh_mode=None,
        )

    assert result == "2026-05-01 00:00:00"
    table.format_cursor_value.assert_called_once_with(initial_value)


def test_get_cursor_value_for_export_ignores_state_when_end_value_is_set() -> None:
    pipeline = MagicMock()
    pipeline.state = {
        "sources": {
            "gcs_parquet_source": {
                "resources": {
                    "client_snapshots": {
                        "last_export_cursor": "2026-05-05 00:45:00",
                    },
                },
            },
        },
    }
    initial_value = datetime(2026, 5, 1, 0, 0, tzinfo=UTC)
    table = SimpleNamespace(
        table_name="client_snapshots",
        cursor_field="partitiontime",
        initial_value=initial_value,
        end_value=datetime(2026, 5, 10, 0, 0, tzinfo=UTC),
        format_cursor_value=MagicMock(return_value="2026-05-01 00:00:00"),
    )

    with disable_run_logger():
        result = get_cursor_value_for_export(
            pipeline,
            table,
            refresh_mode=None,
        )

    assert result == "2026-05-01 00:00:00"
    table.format_cursor_value.assert_called_once_with(initial_value)


def test_get_cursor_value_for_export_no_cursor_field() -> None:
    pipeline = MagicMock()
    pipeline.state = {}
    table = SimpleNamespace(
        table_name="automation_programs",
        cursor_field=None,
        initial_value=datetime(2026, 5, 1, 0, 0, tzinfo=UTC),
        format_cursor_value=MagicMock(return_value="2026-05-01 00:00:00"),
    )

    with disable_run_logger():
        result = get_cursor_value_for_export(
            pipeline,
            table,
            refresh_mode=None,
        )

    assert result is None
    table.format_cursor_value.assert_not_called()
