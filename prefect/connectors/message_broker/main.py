"""Main flow to ingest message broker messages in Prefect."""

import datetime
from collections import namedtuple
from collections.abc import Sequence
from typing import Literal, NamedTuple

from config import CopyIntoConfig, MessageBrokerConfig
from prefect_snowflake import SnowflakeConnector
from snowflake.connector.cursor import SnowflakeCursor
from tabulate import tabulate

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_table_artifact


class CopyIntoTableError(Exception):
    """Custom exception for execution failures in Snowflake `COPY INTO` command."""

    def __init__(
        self,
        table_name: str,
    ) -> None:
        """Initialize the exception with a message."""
        super().__init__(
            f"File was not loaded successfully into Snowflake table {table_name}. "
            f"Please check Snowflake query history.",
        )


@task(
    name="create-snowflake-table",
    description="Creates a Snowflake table (if not exist) with the pre-defined columns "
    "and data types.",
)
def create_snowflake_table(config: MessageBrokerConfig) -> None:
    """Create Snowflake table with the pre-defined columns and data types.

    If integration test mode is enabled, the table will be replaced.

    Args:
        config (Config): Configuration of the Prefect Flow execution to extract Azure
        Service Bus (ASB) data from GCS to Snowflake.

    """
    logger = get_run_logger()

    table_columns = []
    predefined_columns = {
        "RECORD_CONTENT": "OBJECT",
        "RECORD_METADATA": "OBJECT",
        "FILENAME": "VARCHAR",
        "FILE_ROW_NUMBER": "INT",
        "FILE_CONTENT_KEY": "VARCHAR",
        "START_SCAN_TIME": "TIMESTAMP_LTZ",
        "_INSERTED_AT": "TIMESTAMP_NTZ",
    }

    for key, value in predefined_columns.items():
        table_columns.append(f'"{key}" {value}')

    columns_sql = ",\n".join(table_columns)
    logger.debug("Table will be created with columns: %s", columns_sql)

    with SnowflakeConnector.load(config.prefect_snowflake_block) as conn:
        if config.is_integration_test:
            logger.warning("Integration test mode is enabled. Table will be replaced.")

        conn.execute(f"""
            {
            "CREATE TABLE IF NOT EXISTS"
            if not config.is_integration_test
            else "CREATE OR REPLACE TABLE"
        }
            {conn.database}.{conn.schema_}.{config.table_name}
            (\n{columns_sql}\n);
        """)

    logger.info("Successfully created Snowflake table %s.", config.table_name)


@task(
    name="copy-into-snowflake-table",
    description="Creates a Snowflake table (if not exist) with the pre-defined columns "
    "and data types.",
)
def copy_messages_into_snowflake_table(config: MessageBrokerConfig) -> None:
    """Copy files from Google Cloud Storage (GCS) into Snowflake table.

    This function uses the `COPY INTO` command to load files - specifically message
    broker messages - from an external stage into a Snowflake table.

    Args:
        config (Config): Configuration of the Prefect Flow execution to extract Azure
        Service Bus (ASB) data from GCS to Snowflake.

    Raises:
        Exception: _description_

    """
    logger = get_run_logger()
    with SnowflakeConnector.load(config.prefect_snowflake_block) as conn:
        cnx = conn.get_connection()

        with cnx.cursor() as cursor:
            cur = cursor.execute(f"""
                COPY INTO {cnx.database}.{cnx.schema}.{config.table_name}
                FROM @{config.external_stage}/OUTPUT/{config.message_path}/
                FILE_FORMAT = (FORMAT_NAME = '{config.file_format}')
                MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                ON_ERROR = ABORT_STATEMENT
                PURGE = {config.copy_into_options.PURGE}
                FORCE = {config.copy_into_options.FORCE}
                LOAD_UNCERTAIN_FILES = FALSE
                RETURN_FAILED_ONLY = FALSE
                INCLUDE_METADATA = (
                    FILENAME = METADATA$FILENAME,
                    FILE_ROW_NUMBER = METADATA$FILE_ROW_NUMBER,
                    FILE_CONTENT_KEY = METADATA$FILE_CONTENT_KEY,
                    START_SCAN_TIME = METADATA$START_SCAN_TIME,
                    _INSERTED_AT = METADATA$FILE_LAST_MODIFIED
                );
            """)

            if cur:
                result = cur.fetchall()
                result_object = build_result_object(cur, result, log=True)

                for result_row in result_object:
                    file_attr = getattr(result_row, "file", None)
                    status_attr = getattr(result_row, "status", None)
                    first_error_attr = getattr(result_row, "first_error", None)

                    if status_attr == "Copy executed with 0 files processed.":
                        logger.warning("Copy executed with 0 files processed.")
                    elif status_attr != "LOADED":
                        logger.warning(
                            "Status of loading file %s is %s (%s).",
                            file_attr,
                            status_attr,
                            first_error_attr,
                        )
                    else:
                        logger.debug(
                            "File %s loaded successfully into %s.",
                            file_attr,
                            config.table_name,
                        )
                save_result_object_as_artifact(config, result_object)

            else:
                raise CopyIntoTableError(config.table_name)

        logger.debug(
            "Successfully copied files into Snowflake table %s.",
            config.table_name,
        )


def build_result_object(
    cursor: SnowflakeCursor,
    results: list[tuple[str]],
    *,
    log: bool = False,
) -> Sequence[NamedTuple]:
    """Build a list of NamedTuples from Snowflake column metadata.

    Args:
        cursor (SnowflakeCursor): SnowflakeCursor containing column headers.
        results (List[Tuple[str]]): Contains column values.
        log (bool, optional): Logs result to console if True. Defaults to False.

    Returns:
        List[NamedTuple]: Object containing returned result from Snowflake query.

    """
    ResultRow = namedtuple("ResultRow", [col.name for col in cursor.description])  # noqa: PYI024
    result_object = [ResultRow(*result) for result in results]

    if log:
        log_result_object(result_object)

    return result_object


def log_result_object(result_object: Sequence[NamedTuple]) -> None:
    """Log returned result from Snowflake query to console using Tabulate.

    Args:
        result_object (Sequence[NamedTuple]): Object containing returned result from
        Snowflake query.

    """
    logger = get_run_logger()
    table_data = [result_row._asdict() for result_row in result_object]
    tabulate_msg = f"\n{tabulate(table_data, headers='keys', tablefmt='pretty')}"
    logger.info(tabulate_msg)


def save_result_object_as_artifact(
    config: MessageBrokerConfig,
    result_object: Sequence[NamedTuple],
) -> None:
    """Save Snowflake query result from COPY INTO execution as Prefect artifact.

    Each individual COPY INTO commands results in a new artifact. Each artifact is
    saved under an individual feed name.
    """
    logger = get_run_logger()
    table_data = [result_row._asdict() for result_row in result_object]

    create_table_artifact(
        key=f"{config.message_path.lower()}-{datetime.datetime.now(tz=datetime.UTC).strftime('%Y-%m-%d-%H-%M-%S')}",
        table=table_data,
        description=(f"# 🖨️ COPY INTO status | {config.message_path}"),
    )

    logger.info("Created Prefect Artifact with %d rows.", len(table_data))


@flow
def copy_message_broker_messages(  # noqa: D417, PLR0913
    table_name: str,
    message_path: Literal[
        "PurchaseMappings",
        "Profiles",
        "Cards",
        "Cancellations",
        "Aggregations",
        "Customers",
        "TestResults",
        "SmcInteractions",
        "SmcCampaigns",
        "Members",
    ],
    storage_integration: str,
    external_stage: str,
    file_format: str,
    gcs_bucket_name: str,
    prefect_snowflake_block: str,
    *,
    is_integration_test: bool,
    copy_into_options: CopyIntoConfig,
) -> None:
    """Copy Message Broker messages from Google Cloud Storage (GCS) to Snowflake.

    This function orchestrates the creation of a Snowflake table and the copying of
    files from GCS into the Snowflake table.

    It uses Prefect to manage the flow and tasks, ensuring that the process is
    orchestrated and monitored effectively.

    Args:
        table_name (str): Table name in Snowflake where the data will be copied.
        message_path (Literal[
            "PurchaseMappings",
            "Profiles",
            "Cards",
            "Cancellations",
            "Aggregations",
            "Customers",
            "TestResults",
            "SmcInteractions",
            "SmcCampaigns",
            "Members",
        ]): Top level message path to extract from the message broker.
        storage_integration (str): Storage integration name in Snowflake.
        external_stage (str): External stage name in Snowflake.
        file_format (str): File format name in Snowflake.
        gcs_bucket_name (str): Google Cloud Storage (GCS) bucket name to extract.
        prefect_snowflake_block (str): Prefect Snowflake block name.
        is_integration_test (bool): Whether to run the flow in integration test mode. If
        True, the Snowflake table will be replaced.
        copy_into_options (CopyIntoConfig): Additional options for the Snowflake COPY
        INTO command.

    """
    config = MessageBrokerConfig(
        table_name=table_name,
        message_path=message_path,
        storage_integration=storage_integration,
        external_stage=external_stage,
        file_format=file_format,
        gcs_bucket_name=gcs_bucket_name,
        prefect_snowflake_block=prefect_snowflake_block,
        is_integration_test=is_integration_test,
        copy_into_options=copy_into_options,
    )
    create_snowflake_table(config)
    copy_messages_into_snowflake_table(config)
