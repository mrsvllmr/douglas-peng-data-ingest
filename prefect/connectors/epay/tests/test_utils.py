"""Unit tests for read_csv_files in utils.py."""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
from tests.conftest import make_sftp_entry
from utils import read_csv_files

_EXPECTED_ALL_FILES = 2
_MOCK_FILE_SIZE = 999


@pytest.mark.unit
class TestReadCsvFilesFiltering:
    """Verify that read_csv_files applies temporal and country filters correctly."""

    def test_no_filter_downloads_all_files(self, mock_sftp: MagicMock) -> None:
        """Download all files when no filters are applied."""
        with patch("utils.get_run_logger", return_value=MagicMock()):
            list(read_csv_files(mock_sftp, "/remote", None))
        assert mock_sftp.open.call_count == _EXPECTED_ALL_FILES

    def test_country_filter_keeps_matching_files(self, mock_sftp: MagicMock) -> None:
        """Download only files whose name contains the requested country marker."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        t2 = datetime(2025, 2, 15, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1),
            make_sftp_entry("report_CH_20250215.csv", t2),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            list(read_csv_files(mock_sftp, "/remote", None, country="DE"))
        assert mock_sftp.open.call_count == 1
        assert "_DE_" in mock_sftp.open.call_args[0][0]

    def test_country_filter_excludes_non_matching_files(
        self, mock_sftp: MagicMock,
    ) -> None:
        """Skip files that do not match the requested country marker."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_CH_20250201.csv", t1),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            tables = list(read_csv_files(mock_sftp, "/remote", None, country="DE"))
        assert tables == []
        mock_sftp.open.assert_not_called()

    def test_last_modified_skips_files_on_or_before_cutoff(
        self, mock_sftp: MagicMock,
    ) -> None:
        """Skip files whose mtime is on or before the last_modified cutoff."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        t2 = datetime(2025, 2, 15, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1),
            make_sftp_entry("report_DE_20250215.csv", t2),
        ]
        cutoff = datetime(2025, 2, 10, tzinfo=UTC)
        with patch("utils.get_run_logger", return_value=MagicMock()):
            list(read_csv_files(mock_sftp, "/remote", cutoff))
        assert mock_sftp.open.call_count == 1
        assert "20250215" in mock_sftp.open.call_args[0][0]

    def test_end_value_skips_files_after_upper_bound(
        self, mock_sftp: MagicMock,
    ) -> None:
        """Skip files whose mtime is after end_value."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        t2 = datetime(2025, 2, 15, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1),
            make_sftp_entry("report_DE_20250215.csv", t2),
        ]
        end = datetime(2025, 2, 10, tzinfo=UTC)
        with patch("utils.get_run_logger", return_value=MagicMock()):
            list(read_csv_files(mock_sftp, "/remote", None, end_value=end))
        assert mock_sftp.open.call_count == 1
        assert "20250201" in mock_sftp.open.call_args[0][0]

    def test_all_filtered_returns_empty(self, mock_sftp: MagicMock) -> None:
        """Yield no tables when all files are older than the cutoff."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1),
        ]
        cutoff = datetime(2025, 3, 1, tzinfo=UTC)
        with patch("utils.get_run_logger", return_value=MagicMock()):
            tables = list(read_csv_files(mock_sftp, "/remote", cutoff))
        assert tables == []
        mock_sftp.open.assert_not_called()

    def test_files_are_sorted_oldest_first(self, mock_sftp: MagicMock) -> None:
        """Process files in ascending mtime order regardless of listdir_attr order."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        t2 = datetime(2025, 2, 15, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250215.csv", t2),
            make_sftp_entry("report_DE_20250201.csv", t1),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            list(read_csv_files(mock_sftp, "/remote", None))
        opened_paths = [call[0][0] for call in mock_sftp.open.call_args_list]
        assert "20250201" in opened_paths[0]
        assert "20250215" in opened_paths[1]


@pytest.mark.unit
class TestReadCsvFilesMetadataColumns:
    """Verify that the five metadata columns are added with correct values."""

    def _single_table(self, mock_sftp: MagicMock, **kwargs: object) -> pa.Table:
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1, size=_MOCK_FILE_SIZE),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            tables = list(read_csv_files(mock_sftp, "/remote", None, **kwargs))
        assert len(tables) == 1
        return tables[0]

    def test_all_metadata_columns_present(self, mock_sftp: MagicMock) -> None:
        """Append all five metadata columns to every yielded table."""
        table = self._single_table(mock_sftp)
        for col in (
            "file_name",
            "file_last_modified",
            "file_size_bytes",
            "company_id",
            "country",
        ):
            assert col in table.column_names, f"Missing column: {col}"

    def test_file_name_matches_entry_filename(self, mock_sftp: MagicMock) -> None:
        """Set file_name column to the remote filename string."""
        table = self._single_table(mock_sftp)
        assert table.column("file_name").to_pylist()[0] == "report_DE_20250201.csv"

    def test_file_size_bytes_matches_entry_size(self, mock_sftp: MagicMock) -> None:
        """Set file_size_bytes column to the SFTPAttributes st_size value."""
        table = self._single_table(mock_sftp)
        assert all(
            v == _MOCK_FILE_SIZE for v in table.column("file_size_bytes").to_pylist()
        )

    def test_file_last_modified_is_utc_timestamp(self, mock_sftp: MagicMock) -> None:
        """Store file_last_modified as a UTC-aware timestamp column."""
        table = self._single_table(mock_sftp)
        col = table.schema.field("file_last_modified")
        assert pa.types.is_timestamp(col.type)
        assert col.type.tz == "UTC"

    def test_company_id_is_first_four_chars_of_transaction_id(
        self, mock_sftp: MagicMock,
    ) -> None:
        """Derive company_id from the first four characters of TransactionID.

        The CSV fixture contains TransactionIDs '0012-ABC' and '0034-DEF'.
        """
        table = self._single_table(mock_sftp)
        company_ids = table.column("company_id").to_pylist()
        assert company_ids[0] == "0012"
        assert company_ids[1] == "0034"

    def test_country_code_parsed_from_filename(self, mock_sftp: MagicMock) -> None:
        """Parse the two-letter country code from the _XX_ pattern in the filename."""
        table = self._single_table(mock_sftp)
        assert all(v == "DE" for v in table.column("country").to_pylist())

    def test_sftp_open_called_with_full_remote_path(self, mock_sftp: MagicMock) -> None:
        """Open files using the full remote_path/filename path, not just filename."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            list(read_csv_files(mock_sftp, "/remote/reports", None))
        mock_sftp.open.assert_called_once_with(
            "/remote/reports/report_DE_20250201.csv", "rb",
        )

    def test_country_code_is_none_when_absent_from_filename_and_no_param(
        self, mock_sftp: MagicMock,
    ) -> None:
        """Set country to None when filename lacks _XX_ pattern and no country param."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_20250201.csv", t1),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            tables = list(read_csv_files(mock_sftp, "/remote", None))
        assert all(v is None for v in tables[0].column("country").to_pylist())
