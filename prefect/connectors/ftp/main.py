import os
import sys
from datetime import date, timedelta
from typing import List, Literal, Optional

from snowflake.connector.pandas_tools import write_pandas
import snowflake.connector as snowflake
from snowflake.connector.errors import ProgrammingError

from config import Config
from loader import FTPFeedLoader

from prefect import flow, get_run_logger, task
from prefect_snowflake import SnowflakeConnector


@flow
def copy_ftp_datafeeds(
    feed_name: str,
    start_date: date,
    prefect_snowflake_block: str,
    target_table: str,
    updated_at_column_name: str,
    internal_stage_name: Optional[str],
    file_format_name: Optional[str],
    encryption_type: Literal["SNOWFLAKE_SSE", "SNOWFLAKE_FULL"],
    internal_stage_comment: Optional[str],
    relevant_country: Literal["BOTH", "IT", "ES"],
    end_date: Optional[date] = None,
    debug_mode: bool = False,
):

    config = Config(
        feed_name=feed_name,
        target_table=target_table,
        start_date=start_date,
        end_date = end_date,
        prefect_snowflake_block=prefect_snowflake_block,
        internal_stage_name=internal_stage_name,
        file_format_name=file_format_name,
        encryption_type=encryption_type,
        internal_stage_comment=internal_stage_comment,
        relevant_country=relevant_country,
        debug_mode=debug_mode,
        updated_at_column_name = updated_at_column_name,

    )

    date_range = get_date_range_to_extract(config)

    if date_range:
        for feed_date in date_range:
            # To minimise the runtime of the extraction, lookup files are only processed
            # for the most recent date in the time period. As the lookup dataset for the
            # latest feed date also contains all historical lookup rows, this method of
            # processing is possible.
            load_ftp_feeds(
                    config,
                    feed_date,
                )

# https://docs.prefect.io/latest/concepts/tasks/#task-arguments
@task(
    name="Load FTP Data Files",
    # task_run_name="{config.feed_name}-{feed_date}",
)
def load_ftp_feeds(
    config: Config,
    feed_date: date,
):

    feed_loader = FTPFeedLoader(config, feed_date)
    feed_loader.execute()




def get_date_range_to_extract(config: Config) -> Optional[List[date]]:
    """Computes the individual dates to extract from provided configuration input for
    this Prefect Flow execution.

    Typically, the `updated_at_column_name` column from the configuration is used to
    check what the last successfully processed date is for the specific feed in
    Snowflake, so that only new feeds are extracted.

    If both the start and end dates were explicitly specified in the configuration, this
    period is (re)loaded. 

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
            for x in range((date.today() - start_date).days +1 )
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
    """Gets latest timestamp from Snowflake table data feed. Value is computed from configured
    `updated_at_column_name`.

    Args:
        config (Config): Adobe Analytics feed extraction configuration

    Raises:
        ValueError: Snowflake result is not a valid timestamp.

    Returns:
        Optional[date]: _description_
    """
    logger = get_run_logger()
    table_name = config.target_table
    column_name = config.updated_at_column_name

    try:
        with SnowflakeConnector.load(config.prefect_snowflake_block) as conn:
            cnx = conn.get_connection()

            with cnx.cursor() as cursor:
                cur = cursor.execute(
                    (
                        f'SELECT MAX(TRY_TO_DATE(TO_VARCHAR({column_name}))) FROM '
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


# current_date= date.today()
# copy_ftp_datafeeds(feed_name = "local_category_masterdata", start_date='2025-02-12', end_date = '2025-02-13',prefect_snowflake_block="snowflake-ftp-connector", internal_stage_name = "FTP_DATA_FEEDS", file_format_name = "FTP_DATA_FEEDS", encryption_type= "SNOWFLAKE_SSE", internal_stage_comment= "FTP Files Data Feed", relevant_country = "BOTH", target_table="TEST_FTP_CATEGORY_MASTERDATA", updated_at_column_name = "_inserted_at")
