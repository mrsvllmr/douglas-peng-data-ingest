"""Utility functions for processing Adobe Analytics data files.

This module provides functions for querying column headers, processing TSV files,
transposing column headers, and cleaning up database schemas.

"""

import io
import tarfile
import zipfile
from collections.abc import Iterator
from pathlib import Path
from typing import IO, Any

import dlt
import pandas as pd
import pyarrow as pa
from config import AdobeAnalyticsConfig
from dlt.common.schema.typing import TColumnSchema
from dlt.common.storages.fsspec_filesystem import FileItemDict
from dlt.common.typing import TDataItems
from pyarrow import csv as pv
from schema import create_pyarrow_schema, extract_column_names

from prefect import get_run_logger, task


@dlt.transformer(standalone=True)
def extract_tar_files(
    item: FileItemDict,
) -> Iterator[dict[str, bytes | FileItemDict | str]]:
    """Extract all TSV files from the latest Adobe Analytics tar archive.

    Args:
        item (FileItemDict): The file item representing the tar archive

    Returns:
        dict: Dictionary with TSV file names as keys and content info as values

    """
    logger = get_run_logger()
    logger.info("Processing latest file: %s", item["file_name"])

    with (
        item.open("rb") as tar_stream,
        tarfile.open(fileobj=tar_stream, mode="r") as tar,
    ):
        for member in tar.getmembers():
            if not member.isfile() or not member.name.endswith(".tsv"):
                continue

            logger.info("Found TSV file inside tar.gz: %s", member.name)
            extracted_file = tar.extractfile(member)

            if extracted_file is None:
                logger.warning("Failed to extract file: %s", member.name)
                continue

            yield {
                "content": extracted_file.read(),
                "file_obj": item,
                "filename": member.name,
            }


@dlt.transformer(standalone=True)
def process_tsv_content(
    extracted_file: dict,
    columns: list[TColumnSchema],
) -> Iterator[TDataItems]:
    """Process extracted TSV file content.

    Args:
        extracted_file (dict): Dictionary with TSV file information
        columns (list[TColumnSchema]): List of column schemas for the file

    Yields:
        TDataItems: Parsed records from the TSV file

    """
    logger = get_run_logger()
    logger.info("Processing TSV content: %s", extracted_file["filename"])

    # Create a file-like object from the content
    tsv_file = io.BytesIO(extracted_file["content"])
    file_obj = extracted_file["file_obj"]

    if extracted_file["filename"] == "column_headers.tsv":
        yield from process_column_headers_file(tsv_file, file_obj)
    else:
        yield from process_tsv_file(tsv_file, file_obj, columns)


@task(name="Query Column Headers from Snowflake")
def query_column_headers(
    pipeline: dlt.Pipeline,
    config: AdobeAnalyticsConfig,
) -> list[TColumnSchema]:
    """Query column headers from the Snowflake destination table.

    Retrieves column header information from the `column_headers` table in Snowflake
    after it has been loaded, and parses it into a list of column schemas for use
    with data file processing.

    Args:
        pipeline (dlt.Pipeline): The dlt pipeline instance connected to Snowflake
        config (AdobeAnalyticsConfig): Adobe Analytics configuration object

    Returns:
        list[TColumnSchema]: A list of column schema definitions for data files

    Raises:
        ValueError: If the query fails or returns no results

    """
    logger = get_run_logger()
    table_name = f"{config.friendly_tenant_id}_column_headers"

    logger.info("Querying column headers from Snowflake table: %s", table_name)

    column_headers = []

    with pipeline.sql_client() as client:
        table = f"{client.database_name}.{client.dataset_name}.{table_name}"
        query = (
            f"SELECT column_name FROM {table} WHERE file_last_modified = ("  # noqa: S608
            f"SELECT MAX(file_last_modified) FROM {table});"
        )

        with client.execute_query(query) as cursor:
            results = cursor.fetchall()

            if not results:
                error_msg = f"No column headers found in table: {table_name}"
                logger.exception(error_msg)
                raise ValueError(error_msg)

            logger.debug("Successfully retrieved %s column headers.", len(results))

            for row in results:
                header = row[0]
                column_headers.append(
                    {
                        "name": header,
                        "data_type": "text",
                    },
                )

    logger.info(
        "Parsed %s column headers from table %s",
        len(column_headers),
        table_name,
    )
    return column_headers


def process_tsv_file(
    tsv_file: IO[Any],
    file_obj: FileItemDict,
    columns: list[TColumnSchema],
) -> Iterator[pa.Table]:
    """Process a TSV file and yield PyArrow tables with the data in chunks.

    Reads the TSV file in a memory-efficient manner by processing it in chunks
    using PyArrow's CSV reader. For each chunk, adds metadata columns containing
    information about the source file. This approach ensures that large files can
    be processed without excessive memory usage.

    Args:
        tsv_file (IO[Any]): File-like object containing TSV data
        file_obj (FileItemDict): File item dictionary with metadata including
            file_name, modification_date, and size_in_bytes
        columns (list[TColumnSchema]): List of column schemas for parsing the file

    Yields:
        pa.Table: PyArrow table with chunks of data from the TSV file, with
            additional metadata columns appended

    """
    pyarrow_schema = create_pyarrow_schema(columns)
    column_names = extract_column_names(columns)

    read_options = pv.ReadOptions(
        column_names=column_names,
        encoding="iso-8859-1",
    )
    parse_options = pv.ParseOptions(
        delimiter="\t",
        quote_char=False,
    )
    convert_options = pv.ConvertOptions(
        column_types=pyarrow_schema,
        strings_can_be_null=True,
    )

    with pv.open_csv(
        tsv_file,
        read_options=read_options,
        parse_options=parse_options,
        convert_options=convert_options,
    ) as reader:
        for next_chunk in reader:
            if next_chunk is None:
                break
            batch = pa.Table.from_batches([next_chunk])

            with_file_name = batch.append_column(
                "file_name",
                pa.array([file_obj["file_name"]] * batch.num_rows),
            )
            with_modification_date = with_file_name.append_column(
                "file_last_modified",
                pa.array([file_obj["modification_date"]] * batch.num_rows),
            )
            with_size_in_bytes = with_modification_date.append_column(
                "size_in_bytes",
                pa.array([file_obj["size_in_bytes"]] * batch.num_rows),
            )

            yield with_size_in_bytes


def process_column_headers_file(
    tsv_file: IO[Any],
    file_obj: FileItemDict,
) -> Iterator[pa.Table]:
    """Process a TSV file and transpose its columns to rows.

    Takes a TSV file where data is stored as columns and transposes it to rows,
    where each original column becomes a separate row with column name and value.

    Args:
        tsv_file (IO[Any]): File-like object containing TSV data
        file_obj (FileItemDict): File item dictionary with metadata

    Yields:
        dict: Dictionary representing a transposed row with metadata

    """
    column_headers_df = pd.read_csv(
        io.TextIOWrapper(tsv_file, encoding="ISO-8859-1"),
        sep="\t",
        header=None,
    )

    df_transposed = column_headers_df.transpose().reset_index()
    df_transposed.columns = ["id", "column_name"]

    df_transposed["file_name"] = file_obj["file_name"]
    df_transposed["file_last_modified"] = file_obj["modification_date"]
    df_transposed["size_in_bytes"] = file_obj["size_in_bytes"]

    table = pa.Table.from_pandas(df_transposed)

    yield table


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
        directory (str): Local directory path where the file should be saved

    Returns:
        FileItemDict: The original item dictionary, unmodified

    """
    dest_path = Path() / "file_downloads" / item["file_name"]
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    item.fsspec.download(item["file_url"], str(dest_path))

    return item


def process_device_class_file(
    csv_file: IO[Any],
    file_obj: FileItemDict,
) -> Iterator[pa.Table]:
    """Process a Device Class CSV file and yield PyArrow tables with the data.

    Reads a zipped CSV file containing device class information and converts it to a
    PyArrow table. Adds metadata columns about the source file.

    Args:
        csv_file (IO[Any]): File-like object containing zipped CSV data
        file_obj (FileItemDict): File item dictionary with metadata including
            file_name, modification_date, and size_in_bytes

    Yields:
        pa.Table: PyArrow table with data from the CSV file, with
            additional metadata columns appended

    """
    logger = get_run_logger()
    logger.info("Processing zipped device class CSV file: %s", file_obj["file_name"])

    with zipfile.ZipFile(csv_file, "r") as zip_ref:
        csv_files = [f for f in zip_ref.namelist() if f.lower().endswith(".csv")]
        if not csv_files:
            error_msg = "No CSV file found in the zip archive: {}".format(
                file_obj["file_name"],
            )
            raise ValueError(error_msg)

        if len(csv_files) > 1:
            error_msg = "Multiple CSV files found in zip archive: {}. Files: {}".format(
                file_obj["file_name"],
                ", ".join(csv_files),
            )
            logger.exception(error_msg)
            raise ValueError(error_msg)

        csv_filename = csv_files[0]
        logger.info("Extracting CSV file: %s from zip archive", csv_filename)

        with zip_ref.open(csv_filename) as extracted_csv:
            table = pv.read_csv(extracted_csv)

    with_file_name = table.append_column(
        "file_name",
        pa.array([file_obj["file_name"]] * table.num_rows),
    )
    with_modification_date = with_file_name.append_column(
        "file_last_modified",
        pa.array([file_obj["modification_date"]] * table.num_rows),
    )
    with_size_in_bytes = with_modification_date.append_column(
        "size_in_bytes",
        pa.array([file_obj["size_in_bytes"]] * table.num_rows),
    )

    yield with_size_in_bytes
