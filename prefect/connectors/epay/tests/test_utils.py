"""Unit tests for read_csv_files in utils.py."""

from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pytest
from tests.conftest import make_sftp_entry
from utils import _repair_excel_text_prefix_rows, read_csv_files

_EXPECTED_ALL_FILES = 2
_MOCK_FILE_SIZE = 999
_EXPECTED_REPAIRED_TABLE_ROWS = 1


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
        self,
        mock_sftp: MagicMock,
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
        self,
        mock_sftp: MagicMock,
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
        self,
        mock_sftp: MagicMock,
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
        self,
        mock_sftp: MagicMock,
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
            "/remote/reports/report_DE_20250201.csv",
            "rb",
        )

    def test_country_code_is_none_when_absent_from_filename_and_no_param(
        self,
        mock_sftp: MagicMock,
    ) -> None:
        """Set country to None when filename lacks _XX_ pattern and no country param."""
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_20250201.csv", t1),
        ]
        with patch("utils.get_run_logger", return_value=MagicMock()):
            tables = list(read_csv_files(mock_sftp, "/remote", None))
        assert all(v is None for v in tables[0].column("country").to_pylist())


@pytest.mark.unit
class TestRepairExcelTextPrefixRows:
    """Verify _repair_excel_text_prefix_rows handles Excel apostrophe artifacts."""

    def test_no_change_when_all_rows_have_correct_column_count(self) -> None:
        """Return unmodified bytes and 0 when every row has the expected count."""
        content = b"A;B;C\n1;2;3\n4;5;6\n"
        result, count = _repair_excel_text_prefix_rows(content)
        assert result == content
        assert count == 0

    def test_strips_apostrophe_from_field_value(self) -> None:
        """Strip the leading apostrophe from the field value, keeping the field."""
        # Row 2 has "'60465" — apostrophe is stripped, field stays; row remains 4 cols.
        content = b"A;B;C\n1;'60465;60465;3\n"
        result, count = _repair_excel_text_prefix_rows(content)
        assert result == b"A;B;C\n1;60465;60465;3\n"
        assert count == 1

    def test_strips_apostrophe_when_duplicate_follows(self) -> None:
        """Strip the leading apostrophe even when the clean value follows."""
        # Row has "'ABC123" followed by "ABC123"; apostrophe stripped, both fields kept.
        content = b"A;B\n'ABC123;ABC123;val\n"
        result, count = _repair_excel_text_prefix_rows(content)
        assert result == b"A;B\nABC123;ABC123;val\n"
        assert count == 1

    def test_strips_multiple_apostrophe_fields_in_one_row(self) -> None:
        """Strip apostrophes from all matching fields in a row."""
        # Two apostrophe-prefixed fields — both are stripped, fields are kept.
        content = b"A;B;C\n'X;'Y;1;2;3\n"
        result, count = _repair_excel_text_prefix_rows(content)
        assert result == b"A;B;C\nX;Y;1;2;3\n"
        assert count == 1

    def test_strips_only_affected_rows_leaves_others_intact(self) -> None:
        """Strip apostrophes only from rows that have them; leave all others intact."""
        content = b"A;B;C\n1;2;3\n1;'999;999;3\n7;8;9\n"
        result, count = _repair_excel_text_prefix_rows(content)
        assert result == b"A;B;C\n1;2;3\n1;999;999;3\n7;8;9\n"
        assert count == 1

    def test_does_not_strip_decimal_value_with_apostrophe_prefix(self) -> None:
        """Leave decimal values with a leading apostrophe unchanged.

        A German-format decimal like "'0,00" contains a comma so the regex
        ``^'[A-Za-z0-9]+$`` does not match it.  The field is left as-is.
        """
        content = b"A;B;C\n1;'0,00;0,00;EUR\n"
        result, count = _repair_excel_text_prefix_rows(content)
        assert result == content
        assert count == 0

    def test_empty_content_returns_unchanged(self) -> None:
        """Return the original bytes unchanged when content is empty."""
        result, count = _repair_excel_text_prefix_rows(b"")
        assert result == b""
        assert count == 0

    def test_read_csv_files_strips_excel_prefix_apostrophes_automatically(
        self,
        mock_sftp: MagicMock,
    ) -> None:
        """read_csv_files strips Excel text-prefix apostrophes before parsing.

        The artifact row has 4 fields (header has 3), so after apostrophe
        stripping it still has the wrong column count and is skipped by
        invalid_row_handler.  Only the clean row is loaded.
        """
        csv_with_artifact = (
            b"TransactionID;Amount;Currency\n"
            b"0012-ABC;10.00;EUR\n"
            b"'0034DEF;0034DEF;20.00;EUR\n"  # extra field — skipped after strip
        )
        t1 = datetime(2025, 2, 1, tzinfo=UTC).timestamp()
        mock_sftp.listdir_attr.return_value = [
            make_sftp_entry("report_DE_20250201.csv", t1),
        ]
        mock_file = MagicMock()
        mock_file.read.return_value = csv_with_artifact
        mock_file.__enter__ = MagicMock(return_value=mock_file)
        mock_file.__exit__ = MagicMock(return_value=False)
        mock_sftp.open.return_value = mock_file

        with patch("utils.get_run_logger", return_value=MagicMock()):
            tables = list(read_csv_files(mock_sftp, "/remote", None))

        assert len(tables) == 1
        assert tables[0].num_rows == _EXPECTED_REPAIRED_TABLE_ROWS
        ids = tables[0].column("transaction_id").to_pylist()
        assert ids == ["0012-ABC"]
