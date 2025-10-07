import os
import sys
from datetime import date, timedelta
from typing import List, Literal, Optional

from prefect_snowflake import SnowflakeConnector
from snowflake.connector.errors import ProgrammingError

from prefect import flow, get_run_logger, task

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.dirname(SCRIPT_DIR))

from adobe_analytics_gen1.config import Config
from adobe_analytics_gen1.loader import AdobeAnalyticsFeedLoader


@flow(retries=1, retry_delay_seconds=300)
def copy_adobe_analytics_datafeeds(
    feed_name: str,
    updated_at_column_name: Optional[str],
    start_date: date,
    end_date: Optional[date],
    prefect_snowflake_block: str,
    container_name: str,
    internal_stage_name: str,
    file_format_name: str,
    encryption_type: Literal["SNOWFLAKE_SSE", "SNOWFLAKE_FULL"],
    internal_stage_comment: str,
    debug_mode: bool = False,
):
    """Copies Adobe Analytics data feeds from Azure Storage to Snowflake.

    Args:
        feed_name (str): Adobe Analytics feed name, e.g. `parfumerie.dgl.onl.eur.de.prod`
        updated_at_column_name (Optional[str]): Column in DataFiles for computing which files have already been successfully loaded (incremental update).
        start_date (date): Start date of the extraction
        end_date (Optional[date]): End date of the extraction
        prefect_snowflake_block (str): Prefect Block with Snowflake Connector
        account_name (str): Azure Storage account name
        container_name (str): Azure Storage container name
        internal_stage_name (str): Snowflake internal stage name
        file_format_name (str): Snowflake file format name
        encryption_type (Literal[&quot;SNOWFLAKE_SSE&quot;, &quot;SNOWFLAKE_FULL&quot;]): Encryption type of files in Snowflake stage
        internal_stage_comment (str): _description_
        debug_mode (bool, optional): Activating DEBUG mode. Defaults to False.
    """
    config = Config(
        feed_name=feed_name,
        updated_at_column_name=updated_at_column_name,
        start_date=start_date,
        end_date=end_date,
        prefect_snowflake_block=prefect_snowflake_block,
        container_name=container_name,
        internal_stage_name=internal_stage_name,
        file_format_name=file_format_name,
        encryption_type=encryption_type,
        internal_stage_comment=internal_stage_comment,
        debug_mode=debug_mode,
    )
    date_range = get_date_range_to_extract(config)

    if date_range:
        for feed_date in date_range:
            # To minimise the runtime of the extraction, lookup files are only processed
            # for the most recent date in the time period. As the lookup dataset for the
            # latest feed date also contains all historical lookup rows, this method of
            # processing is possible.
            if feed_date == max(date_range):
                load_adobe_analytics_feeds(
                    config,
                    feed_date,
                    process_lookup_files=True,
                )
            else:
                load_adobe_analytics_feeds(
                    config,
                    feed_date,
                    process_lookup_files=False,
                )


# https://docs.prefect.io/latest/concepts/tasks/#task-arguments
@task(
    name="Load Adobe Analytics Data Feeds",
    task_run_name="{config.feed_name}-{feed_date}",
)
def load_adobe_analytics_feeds(
    config: Config,
    feed_date: date,
    process_lookup_files: bool,
):
    feed_loader = AdobeAnalyticsFeedLoader(config, feed_date, process_lookup_files)
    feed_loader.execute()


def get_date_range_to_extract(config: Config) -> Optional[List[date]]:
    """Computes the individual dates to extract from provided configuration input for
    this Prefect Flow execution.

    Typically, the `updated_at_column_name` column from the configuration is used to
    check what the last successfully processed date is for the specific feed in
    Snowflake, so that only new feeds are extracted.

    If both the start and end dates were explicitly specified in the configuration, this
    period is (re)loaded. Today's date - if specified as the end date - is removed
    from the calculation, as feeds are only available up to the previous day.

    Args:
        config (Config): Adobe Analytics feed extraction configuration

    Returns:
        Optional[List[date]]: Date range to extract as a list of individual dates.
    """
    logger = get_run_logger()
    if config.start_date and config.end_date:
        date_range = [
            config.start_date + timedelta(days=x)
            for x in range((config.end_date - config.start_date).days + 1)
        ]
        logger.info(
            f"Time period to extract was set manually. Date range for feed "
            f"{config.feed_name} is set from {min(date_range)} to {max(date_range)}."
        )

        today = date.today()
        if today in date_range:
            logger.warning(
                (
                    f"Today ({today}) was part of the date range and is now removed "
                    f"since feeds are only available for the previous day."
                )
            )
            date_range.remove(today)
        return date_range

    else:
        latest_timestamp = get_latest_timestamp_from_table(config)

        if not latest_timestamp:
            # Set start_date explicitly to value from config. This is especially
            # important if the table does not exist (yet), typically on the very first
            # execution.
            start_date = config.start_date
        else:
            # Adds one day to the latest timestamp because otherwise the already
            # extracted feed date would be processed again.
            start_date = latest_timestamp + timedelta(days=1)

        date_range = [
            start_date + timedelta(days=x)
            for x in range((date.today() - start_date).days)
        ]
        if date_range:
            logger.info(
                f"Time period to extract was not set. Date range for feed "
                f"{config.feed_name} is automatically set from {min(date_range)} "
                f"to {max(date_range)}."
            )
            return date_range
        else:
            # An empty list means that there is no new data for this Prefect Flow
            # execution. `None` is returned.
            logger.warning(
                (
                    f"Start date to extract is already today ({start_date}). "
                    f"No data will be extracted."
                )
            )
            return None


def get_latest_timestamp_from_table(config: Config) -> Optional[date]:
    """Gets latest timestamp from Snowflake table containing event raw data for this
    Adobe Analytics data feed. Value is computed from configured
    `updated_at_column_name`.

    Args:
        config (Config): Adobe Analytics feed extraction configuration

    Raises:
        ValueError: Snowflake result is not a valid timestamp.

    Returns:
        Optional[date]: _description_
    """
    logger = get_run_logger()
    table_name = f"{config.table_name}_RAW_DATA"
    column_name = config.updated_at_column_name

    try:
        with SnowflakeConnector.load(config.prefect_snowflake_block) as conn:
            cnx = conn.get_connection()

            with cnx.cursor() as cursor:
                cur = cursor.execute(
                    (
                        f'SELECT MAX(TRY_TO_DATE("{column_name}")) FROM '
                        f"{conn.database}.{conn.schema_}.{table_name};"
                    )
                )
                if cur:
                    latest_timestamp = cur.fetchone()

    # Exception is expected on first execution of this Prefect flow.
    except ProgrammingError as err:
        msg = f"Table {table_name} does not exist yet. (Log: {err})"
        logger.warning(msg)
        return None

    else:
        if isinstance(latest_timestamp[0], date):
            logger.info(
                f"Latest timestamp of column {column_name} in table {table_name} is "
                f"{latest_timestamp[0]}."
            )
            return latest_timestamp[0]
        else:
            msg = (
                f"Got {latest_timestamp[0]} as timestamp from column {column_name} "
                f"in table {table_name} which is not valid. Please check if table "
                f"exists and datatype column {column_name} is datetime."
            )
            logger.error(msg)
            raise ValueError(msg)


# if __name__ == "__main__":
#     copy_adobe_analytics_datafeeds.serve(name="[SERVE] Extract Adobe Analytics")
