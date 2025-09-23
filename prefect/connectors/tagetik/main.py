"""Main flow to run the tagetik connector in Prefect."""
import os
from datetime import date, timedelta
from pathlib import Path

import dlt
import requests
from config import Config
from dlt.pipeline.pipeline import Pipeline
from prefect_snowflake import SnowflakeConnector
from snowflake.connector.errors import ProgrammingError

from prefect import flow, task
from prefect.logging import get_run_logger

# Change to the directory with the .dlt folder so dlt can find secrets.toml.
file_path = Path(__file__).resolve()
SCRIPT_DIR = Path(file_path).parent
os.chdir(SCRIPT_DIR)


def get_latest_timestamp_from_table(
    table_name: str,
    database: str,
    schema: str,
    prefect_snowflake_block: str,
    column_name: str = "TGK_DATEUPD",
) -> date | None:
    """Retrieve the latest timestamp from a specified column in a Snowflake table.

    Primarily used to fetch the latest 'TGK_DATEUPD' value for incremental data
    loading from Tagetik.

    Args:
        table_name (str): Name of the table to query. Thread-named tables are redirected
        to 'TAGETIK_FACT_TABLE'.
        database (str): Name of the Snowflake database.
        schema (str): Name of the schema containing the table.
        prefect_snowflake_block (str): Name of the Prefect Snowflake connection block.
        column_name (str, optional): Name of the timestamp column. Defaults to
        'TGK_DATEUPD'.

    Returns:
        Optional[date]: The latest timestamp found in the given column, or None if the
        table doesn't exist.

    """
    logger = get_run_logger()
    try:
        with SnowflakeConnector.load(prefect_snowflake_block) as conn:
            cnx = conn.get_connection()

            with cnx.cursor() as cursor:
                cur = cursor.execute(
                    f'SELECT MAX("{column_name}") FROM '    # noqa: S608
                    f"{database}.{schema}.{table_name};",
                )
                if cur:
                    latest_timestamp = cur.fetchone()
    # Exception is expected on first execution of this Prefect flow.
    except ProgrammingError as err:
        msg = f"Table {table_name} does not exist yet. (Log: {err})"
        logger.warning(msg)
        return None
    else:
        logger.info(
            logger.info("Latest timestamp of column %s in table %s is %s.",
                        column_name, table_name, latest_timestamp[0]),
        )
        return latest_timestamp[0]


def create_url_with_added_millisecond(
    timestamp: date, url: str, data_source_code: str,
) -> str:
    """Add 1 ms to the timestamp to ensure the API returns data with a later timestamp.

    Fixes a test issue where records with identical timestamps were not excluded
    correctly.

    Args:
        timestamp (date): The timestamp that needs to have 1 millisecond added.
        url (str): The base URL of the API to which the filter will be appended.
        data_source_code (str): The specific data source code used to query the API.

    Returns:
        str: The complete URL with the filter applied, ready for use in the API request.

    """
    timestamp_with_added_millisecond = timestamp + timedelta(milliseconds=1)
    formatted_timestamp = timestamp_with_added_millisecond.strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ",
    )
    url = (
        url + data_source_code + "?" + "$filter = TGK_DATEUPD gt " + formatted_timestamp
    )
    return url      # noqa: RET504


@task(name="Get the data from the Tagetik Rest API")
def get_tagetik_data(
    base_url: str,
    api_header: dict,
    data_source_code: str,
    latest_timestamp: date | None,
    *,
    debug_mode: bool,
) -> list | None:
    """Fetch data from the Tagetik API for a specific data source.

    If the data source is related to fact tables, the workspace ID in the URL is
    temporarily replaced due to a transitional setup in Tagetik.

    In debug mode, only a limited set of data is fetched (e.g., one record) for testing
    purposes. If the
    timestamp is `None`, all available data for the data source will be retrieved.

    Args:
        base_url (str): The base URL of the Tagetik API.
        api_header (dict): The headers required for authentication.
        data_source_code (str): The specific data source code to query.
        latest_timestamp (Optional[date]): Latest timestamp from the table, or None if
        no data is found.
        debug_mode (bool): If True, limits the data fetch for testing (using $top=1).

    Returns:
        list | None: A list of data retrieved from the API response.

    Raises:
        RuntimeError: If the API request fails.

    """
    logger = get_run_logger()
    logger.info(
       "Initiating request to Tagetik REST API for data source %s", data_source_code,
    )

    if debug_mode:
        url = base_url + data_source_code + "?$top=1"
    elif latest_timestamp is not None:
        url = create_url_with_added_millisecond(
            timestamp=latest_timestamp, url=base_url, data_source_code=data_source_code,
        )
    else:
        url = base_url + data_source_code + "()"

    # currently the fact table is still stored in another workspace in tagetik, here the
    # workspace id for the url is exchanged
    fact_table_source_code = ["000009", "000010", "000011", "000012"]
    if data_source_code in fact_table_source_code:
        final_url = url.replace("006", "PBI")
    else:
        final_url = url

    with requests.Session() as session:
        response = session.get(final_url, headers=api_header, timeout=3600)
        response.raise_for_status()
        data = response.json()
        if not data.get("value"):
            logger.info("No new data found in the API response")
        return data.get("value", [])


@task(name="Load Data to Snowflake")
def load_data_to_snowflake(
    source_data: dict,
    destination_table_name: str,
    source_code: str,
    pipeline: Pipeline,
) -> None:
    """Load data into a Snowflake database using the dlt library.

    If the source code is within the fact_table_source_code, the data will
    be written into the TAGETIK_FACT_TABLE, because the fact_table is currently divided
    into four datasets within tagetik.

    Args:
        source_data (dict): The data to load into Snowflake.
        destination_table_name (str): The name of the destination table in Snowflake.
        source_code (str): The data source code, used to identify fact tables.
        pipeline (Pipeline): The dlt pipeline instance used for loading the data.

    Returns:
        None

    """
    logger = get_run_logger()
    logger.info("Data will be loaded into the %s table", destination_table_name,
)
    fact_table_source_code = ["000009", "000010", "000011", "000012"]

    if source_code in fact_table_source_code:
        load_info = pipeline.run(
            data=source_data,
            table_name="TAGETIK_FACT_TABLE",
            write_disposition="append",
        )
    # This endpoint must be fully refreshed for the time being,
    # as it does not yet contain a timestamp
    elif source_code == "000041":
        load_info = pipeline.run(
            data=source_data,
            table_name=destination_table_name,
            write_disposition="replace",
        )
    else:
        load_info = pipeline.run(
            data=source_data,
            table_name=destination_table_name,
            write_disposition="append",
        )

    logger.info(load_info)


@flow
def load_tagetik_data_to_snowflake(     # noqa: PLR0913
    database_codes: dict,
    base_url: str,
    database_id: str,
    workspace_code: str,
    target_database: str,
    prefect_snowflake_block: str,
    *,
    debug_mode: bool = False,
) -> None:
    """Orchestrat the extraction and loading of data.

    In debug mode, the schema is modified to use a "_TEST" suffix, and limited
    data is fetched for testing purposes.If debug mode is disabled, data is processed
    normally, and timestamps are used to ensure only new data is loaded.

    Args:
        database_codes (dict): A dictionary where the keys are table names and
        the values are corresponding data source codes.
        base_url (str): The base URL of the Tagetik API.
        database_id (str): The ID of the database to be accessed.
        workspace_code (str): The workspace code where the data resides.
        target_database (str): The target Snowflake database where the data will be
        loaded.
        prefect_snowflake_block (str): The Prefect block used for Snowflake connection.
        debug_mode (bool, optional): Enables debug mode with alternative schema usage.
        Default is False.

    """
    logger = get_run_logger()

    config = Config(
        base_url=base_url,
        database_id=database_id,
        workspace_code=workspace_code,
        target_database=target_database,
        prefect_snowflake_block=prefect_snowflake_block,
        dlt_secrets_file_path=".dlt/secrets.toml",
        debug_mode=debug_mode,
    )

    api_url, api_header = config.get_tagetik_credentials()
    config.create_secret_toml()

    with SnowflakeConnector.load(prefect_snowflake_block) as conn:
        target_schema = conn.schema_

    if debug_mode:
        target_schema = target_schema + "_TEST"

    try:
        # These source codes represent the four datasets of the fact table
        # They should all use the same latest timestamp to prevent data inconsisrencies.
        # is not executed in debug mode
        if not debug_mode:
            fact_table_source_codes = {"000009", "000010", "000011", "000012"}
            shared_fact_table_timestamp = get_latest_timestamp_from_table(
                table_name="TAGETIK_FACT_TABLE",
                database=target_database,
                schema=target_schema,
                prefect_snowflake_block=prefect_snowflake_block,
            )

        pipeline = dlt.pipeline(
            pipeline_name="tagetik_pipeline",
            destination="snowflake",
            dataset_name=target_schema,
        )

        for table_name, source_code in database_codes.items():
            try:
                # this endpoint currently has no timestamp within the data
                if debug_mode or source_code == "000041":
                    latest_timestamp_from_table = None
                elif source_code in fact_table_source_codes:
                    latest_timestamp_from_table = shared_fact_table_timestamp
                else:
                    latest_timestamp_from_table = get_latest_timestamp_from_table(
                        table_name=table_name,
                        database=target_database,
                        schema=target_schema,
                        prefect_snowflake_block=prefect_snowflake_block,
                    )

                tagetik_source_data = get_tagetik_data(
                    base_url=api_url,
                    api_header=api_header,
                    data_source_code=source_code,
                    latest_timestamp=latest_timestamp_from_table,
                    debug_mode=debug_mode,
                )

                if tagetik_source_data:
                    logger.info(
                        "New data for %s. Loading to Snowflake.", table_name,
                    )
                    load_data_to_snowflake(
                        tagetik_source_data, table_name, source_code, pipeline,
                    )
                else:
                    logger.info(
                        "No new data for table %s. Skipping loading.", table_name,
                    )

            except RuntimeError:
                logger.exception("Error occured for table %s.", table_name)

    except Exception:
        logger.exception("Critical error in flow execution: %s")

    finally:
        config.delete_secret_toml()
        logger.info("Secret file deleted.")
