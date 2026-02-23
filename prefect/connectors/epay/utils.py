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

from prefect import get_run_logger

_COUNTRY_CODE_RE = re.compile(r"_([A-Z]{2})_")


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
        PyArrow Table, one per RecordBatch, enriched with five metadata
        columns: ``file_name``, ``file_last_modified``, ``file_size_bytes``,
        ``country_code`` (ISO 3166-1 alpha-2, parsed from filename or
        ``country`` param), and ``company_id`` (first four
        characters of ``TransactionID``).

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

        read_options = pv.ReadOptions(encoding="latin-1")
        parse_options = pv.ParseOptions(delimiter=";")
        with pv.open_csv(
            io.BytesIO(content),
            read_options=read_options,
            parse_options=parse_options,
        ) as reader:
            for batch in reader:
                table = pa.Table.from_batches([batch])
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
                yield table
