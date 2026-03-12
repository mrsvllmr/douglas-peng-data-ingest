"""Unit tests for Prefect tasks and flow helpers in main.py."""

from unittest.mock import MagicMock, patch

import pytest
from main import check_host_reachable

_DEFAULT_PORT = 22


@pytest.mark.unit
class TestCheckHostReachable:
    """Tests for the check_host_reachable Prefect task.

    ``check_host_reachable.fn(...)`` calls the underlying function directly
    without requiring an active Prefect run context.
    """

    def test_raises_runtime_error_on_timeout(self) -> None:
        """Raise RuntimeError when the TCP connection times out."""
        with (
            patch("main.get_run_logger", return_value=MagicMock()),
            patch("socket.create_connection", side_effect=TimeoutError("timed out")),
            pytest.raises(RuntimeError, match="not reachable"),
        ):
            check_host_reachable.fn("unreachable.host", port=_DEFAULT_PORT, timeout=1)

    def test_raises_runtime_error_on_os_error(self) -> None:
        """Raise RuntimeError when the TCP connection is refused (OSError)."""
        with (
            patch("main.get_run_logger", return_value=MagicMock()),
            patch(
                "socket.create_connection",
                side_effect=OSError("connection refused"),
            ),
            pytest.raises(RuntimeError, match="not reachable"),
        ):
            check_host_reachable.fn("unreachable.host", port=2222, timeout=1)

    def test_error_message_contains_host_and_port(self) -> None:
        """Include the host and port in the RuntimeError message."""
        with (
            patch("main.get_run_logger", return_value=MagicMock()),
            patch("socket.create_connection", side_effect=OSError("refused")),
            pytest.raises(RuntimeError) as exc_info,
        ):
            check_host_reachable.fn("myhost.example.com", port=2222, timeout=1)
        assert "myhost.example.com" in str(exc_info.value)
        assert "2222" in str(exc_info.value)

    def test_no_exception_when_host_is_reachable(self) -> None:
        """Return without raising when the TCP connection succeeds."""
        mock_conn = MagicMock()
        mock_conn.__enter__ = MagicMock(return_value=mock_conn)
        mock_conn.__exit__ = MagicMock(return_value=False)
        with (
            patch("main.get_run_logger", return_value=MagicMock()),
            patch("socket.create_connection", return_value=mock_conn),
        ):
            check_host_reachable.fn("reachable.host", port=_DEFAULT_PORT, timeout=5)

    def test_default_port_is_22(self) -> None:
        """Use port 22 when no port argument is passed."""
        with (
            patch("main.get_run_logger", return_value=MagicMock()),
            patch("socket.create_connection", side_effect=OSError()) as mock_conn,
            pytest.raises(RuntimeError),
        ):
            check_host_reachable.fn("host", timeout=1)
        _called_host, called_port = mock_conn.call_args[0][0]
        assert called_port == _DEFAULT_PORT
