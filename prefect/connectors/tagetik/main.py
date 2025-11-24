"""Main flow to run the tagetik connector in Prefect."""
import json
import os
import urllib.parse
from datetime import date, timedelta
from pathlib import Path
from urllib.request import Request, urlopen

import dlt
from config import Config
from dlt.pipeline.pipeline import Pipeline
from prefect_snowflake import SnowflakeConnector
from snowflake.connector.errors import ProgrammingError

from prefect import flow, task
from prefect.logging import get_run_logger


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
    filter_str = f"$filter=TGK_DATEUPD gt {formatted_timestamp}"
    encoded_filter = urllib.parse.quote(filter_str, safe="=$,")
    url = f"{url}{data_source_code}?{encoded_filter}"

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
    logger.info(url)
    req = Request(url=url, headers=api_header) #noqa: S310

    with urlopen(req) as response: #noqa: S310
        if response.status != 200:  # noqa: PLR2004
            logger.error("Request failed %s", response.status)
            return []
        response_bytes = response.read()
        response_str = response_bytes.decode("utf-8")
        data = json.loads(response_str)
        if not data.get("value", []):
            logger.info("No new data found in the API repsonse")
        return data.get("value", [])


@task(name="Load Data to Snowflake")
def load_data_to_snowflake(
    source_data: dict,
    destination_table_name: str,
    pipeline: Pipeline,
    write_disposition: str,
) -> None:
    """Load data into a Snowflake database using the dlt library.

    If the source code is within the fact_table_source_code, the data will
    be written into the TAGETIK_FACT_TABLE, because the fact_table is currently divided
    into four datasets within tagetik.

    Args:
        source_data (dict): The data to load into Snowflake.
        destination_table_name (str): The name of the destination table in Snowflake.
        pipeline (Pipeline): The dlt pipeline instance used for loading the data.
        write_disposition (str): write disposition for the dlt pipeline

    Returns:
        None

    """
    logger = get_run_logger()
    logger.info("Data will be loaded into the %s table", destination_table_name,
)
    load_info = pipeline.run(
        data=source_data,
        table_name=destination_table_name,
        write_disposition=write_disposition,
    )

    logger.info(load_info)


@flow
def load_tagetik_data_to_snowflake(  # noqa: C901, PLR0912, PLR0913, PLR0915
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
    # Change to the directory with the .dlt folder so dlt can find secrets.toml.
    file_path = Path(__file__).resolve()
    SCRIPT_DIR = Path(file_path).parent  # noqa: N806
    os.chdir(SCRIPT_DIR)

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
        pipeline = dlt.pipeline(
            pipeline_name="tagetik_pipeline_second_test",
            destination="snowflake",
            dataset_name=target_schema,
        )

        for table_name, table_config in database_codes.items():
            try:
                if "code" in table_config:
                    table_code = table_config["code"]
                    write_disposition = table_config["write_disposition"]
                    timestamp_field = table_config["timestamp_field"]
                    logger.info(write_disposition)
                    if timestamp_field != "None":
                        latest_timestamp_from_table = (
                            get_latest_timestamp_from_table(
                                table_name=table_name,
                                database=target_database,
                                schema=target_schema,
                                prefect_snowflake_block=prefect_snowflake_block,
                            )
                        )
                    else:
                        latest_timestamp_from_table = None

                    tagetik_source_data = get_tagetik_data(
                        base_url=api_url,
                        api_header=api_header,
                        data_source_code=table_code,
                        latest_timestamp=latest_timestamp_from_table,
                        debug_mode=debug_mode,
                    )

                    if tagetik_source_data:
                        logger.info(
                            "New data for %s. Loading to Snowflake.",
                            table_name,
                        )
                        load_data_to_snowflake(
                            tagetik_source_data, table_name,
                            pipeline, write_disposition,
                        )
                    else:
                        logger.info(
                            "No new data for table %s. Skipping loading.", table_name,
                        )

                elif "codes" in table_config:
                    for datasource_obj in table_config["codes"]:
                        table_code = datasource_obj["code"]
                        write_disposition = datasource_obj["write_disposition"]
                        timestamp_field = table_config["timestamp_field"]
                        if timestamp_field != "None":
                            latest_timestamp_from_table = (
                                get_latest_timestamp_from_table(
                                    table_name=table_name,
                                    database=target_database,
                                    schema=target_schema,
                                    prefect_snowflake_block=prefect_snowflake_block,
                                )
                            )
                        else:
                            latest_timestamp_from_table = None

                            tagetik_source_data = get_tagetik_data(
                                base_url=api_url,
                                api_header=api_header,
                                data_source_code=table_code,
                                latest_timestamp=latest_timestamp_from_table,
                                debug_mode=debug_mode,
                            )

                            if tagetik_source_data:
                                logger.info(
                                    "New data for %s. Loading to Snowflake.",
                                    table_name,
                                )
                                load_data_to_snowflake(
                                    tagetik_source_data,
                                    table_name,
                                    pipeline,
                                    write_disposition,
                                )
                            else:
                                logger.info(
                                    "No new data for table %s. Skipping loading.",
                                    table_name,
                                )
                else:
                    logger.error("Incorrect parameter structure for table '%s': "
                    "Neither 'code' nor 'codes' found. This table will be skipped."
                    , table_name)
                    continue

            except RuntimeError:
                logger.exception("Error occured for table %s.", table_name)

    except Exception:
        logger.exception("Critical error in flow execution: %s")

    finally:
        config.delete_secret_toml()
        logger.info("Secret file deleted.")
