import datetime  # noqa: D100
import time
from collections.abc import Iterator

import dlt
import requests
from alert import send_msteams_notification
from config import SnowflakeConfig, ZenloopConfig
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
    column_name: str = "_dlt_load_id",
) -> str | None:
    """Retrieve the latest timestamp from a specified column in a Snowflake table.

    Primarily used to fetch the latest '_dlt_load_id' value for incremental data
    loading from Zenloop.

    Args:
        table_name (str): Name of the table to query.
        database (str): Name of the Snowflake database.
        schema (str): Name of the schema containing the table.
        prefect_snowflake_block (str): Name of the Prefect Snowflake connection block.
        column_name (str, optional): Name of the timestamp column. Defaults to
        '_dlt_load_id'.

    Returns:
        str: Latest timestamp (YYYY-MM-DDTHH:MM:SSZ) or None if no data.

    """
    logger = get_run_logger()
    try:
        with SnowflakeConnector.load(prefect_snowflake_block) as conn:
            logger.info("Connecting to Snowflake to get latest timestamp...")
            cnx = conn.get_connection()

            with cnx.cursor() as cursor:
                cur = cursor.execute(
                    f"SELECT MAX({column_name}) FROM "  # noqa: S608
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
            "Latest timestamp of column %s in table %s is %s.",
            column_name,
            table_name,
            latest_timestamp[0],
        )
        if not latest_timestamp[0]:
            logger.info("No data found in table %s.", table_name)
            return None
        dt_object = datetime.datetime.fromtimestamp(float(latest_timestamp[0]))  # noqa: DTZ006
        return dt_object.strftime("%Y-%m-%dT%H:%M:%SZ")


@task
def get_properties(
    base_url: str,
    survey_id: str,
    api_header: dict,
) -> list[dict]:
    """Fetch the properties for the survey_id.

    Args:
        base_url (str): Base URL for the Zenloop API.
        survey_id (str): ID of the survey to fetch properties for.
        api_header (dict): Headers for the API request, including authorization.

    Returns:
        list[dict]: Properties entries for the survey.

    Raises:
        requests.exceptions.RequestException: If the API request fails.
        ValueError: If the JSON response cannot be parsed.
        KeyError: If the response structure is unexpected.

    """
    logger = get_run_logger()

    try:
        url = f"{base_url}/{survey_id}/answers"
        response = requests.get(url=url, headers=api_header, timeout=30)
        response.raise_for_status()
        data = response.json()
        properties = data.get("properties", [])
        logger.info("Retrieved %d properties for survey %s", len(properties), survey_id)
    except requests.exceptions.RequestException:
        logger.exception("API request failed for survey %s", survey_id)
        raise
    else:
        return properties


@dlt.resource(max_table_nesting=0)
@task
def get_zenloop_data(  # noqa: PLR0913
    base_url: str,
    survey_id: str,
    table_name: str,
    survey_country: str,
    survey_type: str,
    survey_page: str,
    api_header: dict,
    latest_timestamp: str | None = None,
    *,
    debug_mode: bool = False,
) -> Iterator[list[dict]]:
    """Fetch Zenloop survey answers from the API and yield them in pages.

    This function retrieves survey answers from the Zenloop API, handling pagination
    and retries for failed requests. Crucially, it enriches each survey answer record
    with additional metadata before yielding the data.It can fetch all-time data or
    incremental updates based on a 'latest_timestamp'.

    Args:
        base_url (str): Base URL for the Zenloop API.
        survey_id (str): ID of the survey to fetch answers for.
        table_name (str): Name of the Snowflake table to load data into.
        survey_country (str): Country associated with the survey.
        survey_type (str): Type of the survey.
        survey_page (str): Page number of the survey.
        api_header (dict): Headers for the API request, including authorization.
        latest_timestamp (str | None, optional): The latest timestamp to filter answers.
        debug_mode (bool, optional): Load subset of data for debugging.

    Yields:
        Iterator[list[dict]]: Generator yielding enriched survey answers.

    """
    logger = get_run_logger()
    params = {"page": 1}
    max_retries = 3
    if debug_mode:
        total_pages = 1
        logger.info("Debug mode is ON. Only loading first page of data.")
    else:
        if latest_timestamp:
            params.update(
                {
                    "date_shortcut": "custom",
                    "date_from": latest_timestamp,
                    "date_to": datetime.datetime.now().strftime("%Y-%m-%dT%H:%M:%SZ"),  # noqa: DTZ005
                },
            )
        else:
            params["date_shortcut"] = "all_time"

        try:
            response = requests.get(
                f"{base_url}/{survey_id}/answers",
                headers=api_header,
                params=params,
                timeout=260,
            )
            response.raise_for_status()
            data = response.json()
            total_pages = data.get("meta", {}).get("total_pages")
            logger.info("Total Pages %s", total_pages)
        except requests.exceptions.RequestException:
            logger.exception(
                "Initial API request for total pages failed for survey %s",
                survey_id,
            )
            return

    for page in range(1, total_pages + 1):
        params["page"] = page
        attempt = 0

        while attempt <= max_retries:
            try:
                response = requests.get(
                    f"{base_url}/{survey_id}/answers",
                    headers=api_header,
                    params=params,
                    timeout=60,
                )
                response.raise_for_status()
                data = response.json()
                break
            except requests.exceptions.RequestException:
                logger.exception(
                    "Failed to fetch page %s (attempt %s/%s):",
                    page,
                    attempt + 1,
                    max_retries + 1,
                )
                attempt += 1
                if attempt <= max_retries:
                    logger.warning("Retrying in 5 seconds...")
                    time.sleep(5)
                else:
                    logger.exception("Max retries reached for page %s. Skipping.", page)
                    return

        answers = data.get("answers", [])
        active = data.get("survey", [])
        status_message = active["status"]
        survey_status = status_message == "active"

        additional_info = {
            "survey_id": survey_id,
            "table": table_name,
            "country": survey_country,
            "type": survey_type,
            "survey_page": survey_page,
            "active": survey_status,
        }

        # Enrich each survey answer with metadata and yield the current page of records
        # as a generator.
        records = [{**dict(answer), **additional_info} for answer in answers]
        yield records

        logger.info("Page %s of %s processed", page, total_pages)


@task
def load_data_to_snowflake(
    source_data: list,
    destination_table: str,
    pipeline_full_refresh: bool,  # noqa: FBT001
    pipeline: Pipeline,
) -> None:
    """Load data to Snowflake using the provided pipeline.

    This function loads data into a specified Snowflake table using a DLT pipeline.
    It supports both full refresh and incremental loading based on the
    `pipeline_full_refresh`

    Args:
        source_data (list): The data to be loaded into Snowflake.
        destination_table (str): Target Snowflake table name.
        pipeline_full_refresh (bool):  Replace table if True, append if False.
        pipeline (Pipeline): The DLT pipeline instance used for loading data.

    """
    logger = get_run_logger()
    logger.info("starting data load to Snowflake...")

    if pipeline_full_refresh:
        write_disposition = "replace"
        logger.info(
            "Full refresh enabled. Replacing data in table %s.",
            destination_table,
        )
    else:
        write_disposition = "append"
        logger.info(
            "Loading data to table %s with write disposition %s.",
            destination_table,
            write_disposition,
        )

    load_info = pipeline.run(
        data=source_data,
        write_disposition=write_disposition,
        table_name=destination_table,
    )
    logger.info(load_info)


@flow(
    name="load_zenloop_data_to_snowflake",
    on_failure=[send_msteams_notification("zenloop", event="failure")],
    on_crashed=[send_msteams_notification("zenloop", event="crash")],
)
def load_zenloop_data_to_snowflake(  # noqa: PLR0913, D417
    zenloop_surveys: dict,
    base_url: str,
    zenloop_database: str,
    *,
    full_refresh: bool = False,
    debug_mode: bool = False,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Load Zenloop data to Snowflake.

    This flow orchestrates the end-to-end process of extracting data from the Zenloop
    API, transforming it, and loading it into Snowflake. It iterates through configured
    surveys, determines the loading strategy (full refresh or incremental), fetches data
    page by page, and loads it using a dlt pipeline.

    Args:
        zenloop_surveys (dict): A dictionary containing survey IDs and their metadata.
        base_url (str): The base URL for the Zenloop API.
        zenloop_database (str): The name of the Snowflake database to load data into.
        zenloop_schema (str): The name of the Snowflake schema to load data into.
        full_refresh (bool, optional): If True, fully refresh data. Defaults to False.
        debug_mode (bool, optional): If True, enables debug mode to load subset of data.

    """
    logger = get_run_logger()
    logger.info(
        "Starting to load Zenloop data to Snowflake. Degug mode: %s",
        debug_mode,
    )

    config = SnowflakeConfig(target_database=zenloop_database)
    config.set_snowflake_credentials()

    zenloop_config = ZenloopConfig()
    api_key = zenloop_config.get_zenloop_credentials()
    api_header = {"Authorization": f"Bearer {api_key}"}

    zenloop_dataset_name = "zenloop_data_test" if debug_mode else "zenloop_data"

    for survey_id, info in zenloop_surveys.items():
        table_name = info["table"]
        survey_name = info["survey_name"]
        country = survey_name.split(" - ")[0]
        survey_type = survey_name.split(" - ")[1]
        survey_page = survey_name.split(" - ")[2]

        pipeline = dlt.pipeline(
            pipeline_name="zenloop_to_snowflake",
            destination="snowflake",
            dataset_name=zenloop_dataset_name,
        )
        if full_refresh or debug_mode:
            latest_timestamp = None
        else:
            latest_timestamp = get_latest_timestamp_from_table(
                table_name=table_name,
                database=config.database,
                schema=config.schema,
                prefect_snowflake_block=config.snowflake_destination_block,
            )
            # Execute only when timestamp is None, indicating the table hasn't been
            # loaded yet. This should run only when a new survey is added to the
            # deployment.
            if latest_timestamp is None:
                load_data_to_snowflake(
                    source_data=get_properties(
                        base_url=base_url,
                        survey_id=survey_id,
                        api_header=api_header,
                    ),
                    destination_table=table_name,
                    pipeline_full_refresh=False,
                    pipeline=pipeline,
                )

        logger.info(
            "Latest timestamp for %s is %s.",
            table_name,
            latest_timestamp,
        )

        load_data_to_snowflake(
            source_data=get_zenloop_data(
                base_url=base_url,
                survey_id=survey_id,
                table_name=table_name,
                survey_country=country,
                survey_type=survey_type,
                survey_page=survey_page,
                api_header=api_header,
                latest_timestamp=latest_timestamp,
                debug_mode=debug_mode,
            ),
            destination_table=table_name,
            pipeline_full_refresh=full_refresh,
            pipeline=pipeline,
        )
