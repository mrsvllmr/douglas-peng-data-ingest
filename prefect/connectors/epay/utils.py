"""Utility functions for the Epay SFTP connector.

This module provides helpers for reading CSV files from an SFTP server
and cleaning up dlt pipeline state after integration test runs.
"""

import io
import re
from collections.abc import Iterator
from datetime import UTC, datetime

import paramiko
import pyarrow as pa
import pyarrow.compute as pc
from pyarrow import csv as pv
from schema import apply_schema

from prefect import get_run_logger

_COUNTRY_CODE_RE = re.compile(r"_([A-Z]{2})_")
# Excel "store as text" prefix: a leading apostrophe followed by an alphanumeric
# character.  When these cells are exported to CSV the apostrophe is written
# literally, creating an extra semicolon-delimited field in the row.
_EXCEL_PREFIX_FIELD_RE = re.compile(rb"^'[A-Za-z0-9]")


def _repair_excel_text_prefix_rows(
    content: bytes,
    delimiter: bytes = b";",
) -> tuple[bytes, int]:
    """Remove Excel leading-apostrophe fields that create spurious CSV columns.

    When a numeric or alphanumeric cell is formatted as "text" in Excel, some
    export tools write the display-only apostrophe as a literal character
    (e.g. ``'60465555536405181``).  This adds an extra semicolon-delimited
    field and causes PyArrow to reject the row with
    "Expected N columns, got N+1".

    For every data row whose field count is exactly *one more* than the header
    row's column count, this function removes all fields that match the Excel
    text-prefix pattern (``^'[A-Za-z0-9]``).  If exactly one such field was
    present and removing it restores the expected column count the row is
    repaired; otherwise the row is left unchanged so that the
    ``invalid_row_handler`` fallback can log and skip it.

    Args:
        content: Raw CSV file bytes (any single-byte encoding such as latin-1).
        delimiter: Field delimiter as bytes.  Defaults to ``b";"``.

    Returns:
        ``(repaired_bytes, repaired_row_count)`` where *repaired_row_count* is
        the number of rows that were successfully fixed.

    """
    lines = content.splitlines(keepends=True)
    if not lines:
        return content, 0

    expected = len(lines[0].rstrip(b"\r\n").split(delimiter))
    repaired_count = 0
    result = [lines[0]]
    for line in lines[1:]:
        stripped = line.rstrip(b"\r\n")
        fields = stripped.split(delimiter)
        if len(fields) == expected + 1:
            cleaned = [f for f in fields if not _EXCEL_PREFIX_FIELD_RE.match(f)]
            if len(cleaned) == expected:
                suffix = line[len(stripped) :]
                result.append(delimiter.join(cleaned) + suffix)
                repaired_count += 1
                continue
        result.append(line)
    return b"".join(result), repaired_count


def read_csv_files(
    sftp: paramiko.SFTPClient,
    remote_path: str,
    last_modified_value: datetime | None,
    end_value: datetime | None = None,
    country: str | None = None,
) -> Iterator[pa.Table]:
    """List, pre-filter, download and parse CSV files from an SFTP directory.

    Files are sorted by modification time (oldest-first) so that dlt's
    incremental cursor advances in chronological order. Files whose mtime
    is at or before `last_modified_value` are skipped without being
    downloaded. Files whose mtime is after `end_value` are also skipped.

    Args:
        sftp: An active SFTPClient instance.
        remote_path: Remote directory path to list and download files from.
        last_modified_value: Incremental cursor last value from dlt state.
            Files modified at or before this timestamp are skipped.
        end_value: Optional upper bound for file mtime. Files modified after
            this timestamp are skipped. Intended for debugging only.
        country: ISO 3166-1 alpha-2 country code (e.g. "DE", "CH"). When set,
            only files whose name contains ``_XX_`` are processed.

    Yields:
        PyArrow Table, one per CSV file, enriched with five metadata
        columns: ``file_name``, ``file_last_modified``, ``file_size_bytes``,
        ``country`` (ISO 3166-1 alpha-2, parsed from filename or
        ``country`` param), and ``company_id`` (first four
        characters of the ``TransactionID`` source column).

    """
    logger = get_run_logger()
    entries = sorted(sftp.listdir_attr(remote_path), key=lambda e: e.st_mtime)

    if country:
        country_marker = f"_{country.upper()}_"
        entries = [e for e in entries if country_marker in e.filename]
        logger.info(
            "Filtering to country %s: %d file(s) found.",
            country.upper(),
            len(entries),
        )

    if last_modified_value:
        skipped = sum(
            1
            for e in entries
            if datetime.fromtimestamp(e.st_mtime, tz=UTC) <= last_modified_value
        )
        logger.info(
            "Skipping %d file(s) modified on or before %s.",
            skipped,
            last_modified_value,
        )

    if end_value:
        logger.info("Limiting to files modified on or before %s.", end_value)

    for entry in entries:
        mtime = datetime.fromtimestamp(entry.st_mtime, tz=UTC)
        if last_modified_value and mtime <= last_modified_value:
            continue
        if end_value and mtime > end_value:
            continue

        logger.info(
            "Downloading %s (%d bytes, mtime: %s)",
            entry.filename,
            entry.st_size,
            mtime,
        )

        # Derive country code: try to parse from filename first, fall back to param.
        match = _COUNTRY_CODE_RE.search(entry.filename)
        country_code = (
            match.group(1) if match else (country.upper() if country else None)
        )

        with sftp.open(f"{remote_path}/{entry.filename}", "rb") as f:
            content = f.read()

        # Capture the loop variable explicitly so that the closure below does not
        # reference it by name (which would trigger B023 and potentially log the
        # wrong filename if the function were ever called outside this iteration).
        filename = entry.filename

        content, repaired_count = _repair_excel_text_prefix_rows(content)
        if repaired_count:
            logger.warning(
                "Repaired %d row(s) in %s: Excel text-prefix field(s) stripped.",
                repaired_count,
                filename,
            )

        invalid_row_count = 0

        def _skip_invalid_row(
            invalid_row: pv.InvalidRow,
            _filename: str = filename,
        ) -> str:
            nonlocal invalid_row_count
            invalid_row_count += 1
            logger.warning(
                "Skipping invalid row in %s (expected %d columns, got %d): %s…",
                _filename,
                invalid_row.expected_columns,
                invalid_row.actual_columns,
                invalid_row.text[:120],
            )
            return "skip"

        read_options = pv.ReadOptions(encoding="latin-1")
        parse_options = pv.ParseOptions(
            delimiter=";",
            invalid_row_handler=_skip_invalid_row,
        )
        # Force every source column to string so that PyArrow never infers a
        # numeric type (e.g. int64 for all-digit PAN or EAN values).  Type
        # inference is file-by-file; when one file produces int64 and the next
        # produces string for the same column the parquet writer rejects the
        # batch with a schema-mismatch error.  Keeping everything as string is
        # the safest baseline — downstream dbt models own the casting.
        _header_cols = [
            f.decode("latin-1").strip()
            for f in content.split(b"\n")[0].rstrip(b"\r").split(b";")
        ]
        convert_options = pv.ConvertOptions(
            column_types={col: pa.string() for col in _header_cols},
        )
        # Use read_csv (full, synchronous read) rather than open_csv (streaming).
        # open_csv delivers batches through an IPC queue; invalid_row_handler only
        # intercepts during the CSV parse phase and does not suppress errors that
        # bubble up through pyarrow/ipc.pxi during batch delivery.  read_csv applies
        # the handler inline before any IPC layer, so malformed rows are reliably
        # dropped.  The whole file is already in memory (f.read() above), so there
        # is no memory trade-off between the two approaches.
        table = pv.read_csv(
            io.BytesIO(content),
            read_options=read_options,
            parse_options=parse_options,
            convert_options=convert_options,
        )
        n = table.num_rows
        table = table.append_column(
            "country",
            pa.array([country_code] * n, type=pa.string()),
        )
        # First four characters of TransactionID (e.g. terminal/country prefix).
        table = table.append_column(
            "company_id",
            pc.utf8_slice_codeunits(table.column("TransactionID"), 0, 4),
        )
        table = table.append_column(
            "file_name",
            pa.array([entry.filename] * n, type=pa.string()),
        )
        table = table.append_column(
            "file_last_modified",
            pa.array([mtime] * n, type=pa.timestamp("us", tz="UTC")),
        )
        table = table.append_column(
            "file_size_bytes",
            pa.array([entry.st_size] * n, type=pa.int64()),
        )
        table = apply_schema(table)
        yield table

        if invalid_row_count:
            logger.warning(
                "Skipped %d invalid row(s) in %s.",
                invalid_row_count,
                filename,
            )
