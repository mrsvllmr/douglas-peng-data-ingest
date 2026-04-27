"""Main function to upload from Snowflake to Azure Blob Storage."""

from alert import send_msteams_notification
from config import Config
from uploader import AzureBlobFileUploader

from prefect import flow, task


@flow(
    on_failure=[send_msteams_notification("azure_blob", event="failure")],
    on_crashed=[send_msteams_notification("azure_blob", event="crash")],
)
def snowflake_to_azure_blob(  # noqa: PLR0913, D417
    prefect_snowflake_block: str,
    source_database: str,
    source_schema: str,
    source_table: str,
    target_environment: str,
    header: list[str] | None,
    file_name: str,
    file_path: str,
    threshold: int,
    *,
    query_filter: str = "",
    debug_mode: bool = False,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Transfer given Snowflake table to Azure Blob as csv file.

    Args:
        prefect_snowflake_block (str): Name of block to use to connect to snowflake.
        source_database (str): Snowflake database name.
        source_schema (str): Snowflake schema name.
        source_table (str): Snowflake table/view name.
        target_environment (str): Environment of the blob (S1, P1, etc.).
        header (List[str] | None): List of header columns, if None no Header is written
        file_name (str): Name to save the dataset.
        file_path (str): Path to save the dataset.
        threshold (int): Minimum number of rows required to proceed.
        query_filter (str, optional): SQL filter to apply to the query. Defaults to "".
        debug_mode (bool, optional): Activating DEBUG mode. Defaults to False.

    """
    config = Config(
        prefect_snowflake_block=prefect_snowflake_block,
        source_database=source_database,
        source_schema=source_schema,
        source_table=source_table,
        target_environment=target_environment,
        header=header,
        file_name=file_name,
        file_path=file_path,
        threshold=threshold,
        query_filter=query_filter,
        debug_mode=debug_mode,
    )
    transfer_snowflake_source_to_azure_blob(config)


@task(
    name="Transfer Data from Snowflake to Azure Blob",
    task_run_name="{config.source_table}",
)
def transfer_snowflake_source_to_azure_blob(
    config: Config,
) -> None:
    """Extract data from Snowflake and loads them into Azure Blob Storage.

    Args:
        config (Config): Configuration of the Prefect Flow execution to
            extract data from Snowflake to Azure Blob Storage.

    """
    uploader = AzureBlobFileUploader(config)
    uploader.create_and_upload_file()
