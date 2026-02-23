"""Shared fixtures for the Epay connector test suite."""

import sys
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import paramiko
import pytest

# Make the connector module importable by its bare names (config, client, utils, main),
# matching how production code imports it when Prefect sets the PYTHONPATH.
sys.path.insert(0, str(Path(__file__).parents[1]))

_CSV_CONTENT = (
    b"TransactionID;Amount;Currency\n0012-ABC;10.00;EUR\n0034-DEF;20.00;EUR\n"
)


def make_sftp_entry(
    filename: str,
    mtime: float,
    size: int = 100,
) -> paramiko.SFTPAttributes:
    """Build a minimal SFTPAttributes entry for use in tests.

    Args:
        filename: Remote file name.
        mtime: Modification time as a POSIX timestamp.
        size: File size in bytes.

    Returns:
        A populated SFTPAttributes instance.

    """
    entry = paramiko.SFTPAttributes()
    entry.filename = filename
    entry.st_mtime = mtime
    entry.st_size = size
    return entry


@pytest.fixture
def csv_content() -> bytes:
    """Return minimal semicolon-delimited CSV bytes with a TransactionID column."""
    return _CSV_CONTENT


@pytest.fixture
def mock_sftp(csv_content: bytes) -> MagicMock:
    """Return a mock SFTPClient pre-loaded with two DE CSV files.

    ``sftp.open()`` is configured as a context manager whose ``read()``
    returns *csv_content* so real PyArrow parsing runs against the bytes.

    Returns:
        MagicMock spec'd to SFTPClient with two DE report entries.

    """
    t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
    t2 = datetime(2025, 2, 15, tzinfo=UTC).timestamp()

    sftp = MagicMock(spec=paramiko.SFTPClient)
    sftp.listdir_attr.return_value = [
        make_sftp_entry("report_DE_20250201.csv", t1, size=200),
        make_sftp_entry("report_DE_20250215.csv", t2, size=300),
    ]

    mock_file = MagicMock()
    mock_file.read.return_value = csv_content
    mock_file.__enter__ = MagicMock(return_value=mock_file)
    mock_file.__exit__ = MagicMock(return_value=False)
    sftp.open.return_value = mock_file

    return sftp
