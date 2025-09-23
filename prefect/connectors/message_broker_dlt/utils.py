"""Utility functions for processing Message Broker data files.

This module provides functions for cleaning up database schemas and
copying files locally for debugging purposes.

"""

import datetime
import hashlib
import json
from collections.abc import Iterator
from pathlib import Path

import dlt
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.sources import TDataItems

from prefect import get_run_logger


@dlt.transformer
def read_json_files(
    items: Iterator[FileItemDict],
    chunk_size: int = 1000,
) -> Iterator[TDataItems]:
    """Process JSONL files and enrich records with metadata.

    Reads files from Message Broker where each line is a valid JSON object.
    Enriches each record with metadata including filename, modification date,
    file size, row number, file checksum, and processing timestamp.

    Args:
        items (Iterator[FileItemDict]): Iterator of FileItemDict objects containing
            file metadata and access methods
        chunk_size (int, optional): Number of records to yield at once.
            Defaults to 1000.

    Yields:
        Iterator[TDataItems]: Processed records from the JSONL files with added metadata

    """
    logger = get_run_logger()

    for file_obj in items:
        logger.info("Processing file: %s", file_obj["file_name"])

        with file_obj.open() as json_file_for_checksum:
            file_content = json_file_for_checksum.read()
            file_content_key = hashlib.sha256(file_content).hexdigest()
            logger.debug("File checksum (SHA256): %s", file_content_key)

        with file_obj.open() as json_file:
            lines_chunk = []
            try:
                start_scan_time = datetime.datetime.now(
                    tz=datetime.UTC,
                )
                for file_row_number, line in enumerate(json_file, 1):
                    stripped_line = line.strip()
                    if not stripped_line:
                        continue
                    try:
                        item = json.loads(stripped_line)
                    except json.JSONDecodeError:
                        logger.warning(
                            "Skipping malformed JSON in file %s at row %d: %s",
                            file_obj["file_name"],
                            file_row_number,
                            line,
                        )
                        continue

                    item["filename"] = file_obj["file_name"]
                    item["_inserted_at"] = file_obj["modification_date"]
                    item["size_in_bytes"] = file_obj["size_in_bytes"]
                    item["file_row_number"] = file_row_number
                    item["file_content_key"] = file_content_key
                    item["start_scan_time"] = start_scan_time

                    lines_chunk.append(item)
                    if len(lines_chunk) >= chunk_size:
                        yield lines_chunk
                        lines_chunk = []

            except json.JSONDecodeError:
                if lines_chunk:
                    # Yield any successfully parsed records before logging
                    yield lines_chunk
                    lines_chunk = []
                logger.exception(
                    "Failed to decode JSON file: %s",
                    file_obj["file_name"],
                )

        if lines_chunk:
            yield lines_chunk


def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
    """Clean up the database schema after integration tests.

    Drops the entire schema created during the integration test run
    to ensure a clean state for subsequent test runs. This function is only
    executed when `integration_test_mode` is enabled in the configuration.

    Args:
        pipeline (dlt.Pipeline): The dlt pipeline instance that was used for loading

    Returns:
        None

    """
    logger = get_run_logger()

    with (
        pipeline.sql_client() as client,
        client.execute_query(
            f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
        ) as cursor,
    ):
        result = cursor.fetchone()
        if result:
            logger.info(
                "Integration test mode is enabled. Dropping schema %s.%s.",
                client.database_name,
                client.dataset_name,
            )
            logger.info("%s", result[0])


def copy_files_to_local_dir(item: FileItemDict) -> FileItemDict:
    """Copy a remote file to a local directory.

    Downloads a file specified in the FileItemDict from its remote location
    to a local directory, creating any necessary parent directories.

    Args:
        item (FileItemDict): Dictionary containing file information including
            `file_name` and `file_url`

    Returns:
        FileItemDict: The original item dictionary, unmodified

    """
    dest_path = Path() / "file_downloads" / item["file_name"]
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    item.fsspec.download(item["file_url"], str(dest_path))

    return item
