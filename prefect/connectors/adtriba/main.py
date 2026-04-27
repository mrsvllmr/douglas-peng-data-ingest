"""Prefect flow for Snowflake data to Adtriba delivery."""

import sys
import tempfile
from datetime import date, datetime, timedelta
from enum import Enum
from pathlib import Path
from typing import Any, NamedTuple

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytz
from alert import send_msteams_notification
from config import Config
from models import S3CredentialsBlock
from prefect_snowflake.database import SnowflakeConnector
from queries import OFFLINE_QUERY, ONLINE_QUERY

from prefect import flow, get_run_logger, task

sys.path.append(Path(__file__).parents[1])


class ConversionType(Enum):
    """Enum for conversion types."""

    ONLINE = "online"
    OFFLINE = "offline"


class DateRange(NamedTuple):
    """Date range for data processing."""

    start_date: date
    end_date: date


@task(name="Write pandas dataframe to S3")
def write_to_s3(
    df: pd.DataFrame,
    s3_credentials: S3CredentialsBlock,
    path: str,
    config: Config,
) -> None:
    """Write DataFrame to S3 as Parquet file."""
    logger = get_run_logger()

    logger.info("Converting DataFrame to Parquet")

    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as temp_file:
        table = pa.Table.from_pandas(df)
        pq.write_table(table, temp_file.name)
        temp_filepath = temp_file.name

    s3_full_path = f"{s3_credentials.s3_bucket}/{path}"
    logger.info("Uploading to S3: %s", s3_full_path)

    if config.debug_mode:
        logger.info("[🚨 DEBUG MODE] Would upload to %s", s3_full_path)
        Path(temp_filepath).unlink(missing_ok=True)
        return

    s3_client = boto3.client(
        "s3",
        aws_access_key_id=s3_credentials.s3_key_id,
        aws_secret_access_key=s3_credentials.s3_secret_key.get_secret_value(),
    )

    try:
        with Path.open(Path(temp_filepath), "rb") as f:
            object_data = f.read()
            s3_client.put_object(
                Body=object_data,
                Bucket=s3_credentials.s3_bucket,
                Key=path,
            )
        logger.info("Successfully uploaded to %s", s3_full_path)
    finally:
        # Clean up the temporary file
        Path(temp_filepath).unlink(missing_ok=True)


@task(name="Process Conversion Data (Online or Offline)")
def process_conversion_data_for_date_range(
    conversion_type: ConversionType,
    config: Config,
    snowflake_connector: SnowflakeConnector,
    s3_credentials: S3CredentialsBlock,
    date_range: DateRange,
) -> None:
    """Process conversion data for a date range.

    Args:
        conversion_type (ConversionType): The type of conversion data to process
        config (Config): The configuration for the flow
        snowflake_connector (SnowflakeConnector): The Snowflake connector
        s3_credentials (S3CredentialsBlock): The S3 credentials
        date_range (DateRange): The start and end dates for data processing

    """
    logger = get_run_logger()

    if conversion_type == ConversionType.ONLINE:
        query_template = ONLINE_QUERY
        path_format = config.s3_online_path
        column_names = [
            "date",
            "country",
            "brand",
            "conversion_name",
            "currency",
            "total_transactions",
            "total_revenue",
        ]
        logger_prefix = "online"
    else:
        query_template = OFFLINE_QUERY
        path_format = config.s3_offline_path
        column_names = [
            "date",
            "country",
            "brand",
            "conversion_event",
            "currency",
            "conversions",
            "revenue",
        ]
        logger_prefix = "offline"

    with snowflake_connector as connector:
        current_date = date_range.start_date
        while current_date <= date_range.end_date:
            logger.info("Processing %s data for date: %s", logger_prefix, current_date)
            query = query_template.format(dt=current_date, database=connector.database)
            path = path_format.format(current_date)

            all_rows = []
            while True:
                new_rows = connector.fetch_many(query, size=1000)
                if not new_rows:
                    break
                all_rows.extend(new_rows)

            results_df = pd.DataFrame(all_rows, columns=column_names)
            logger.info(results_df.head())

            if (
                conversion_type == ConversionType.ONLINE
                and "total_revenue" in results_df.columns
                and results_df["total_revenue"].dtype != "float64"
            ):
                results_df["total_revenue"] = results_df["total_revenue"].astype(
                    "float64",
                )
            elif (
                conversion_type == ConversionType.OFFLINE
                and "revenue" in results_df.columns
                and results_df["revenue"].dtype != "float64"
            ):
                results_df["revenue"] = results_df["revenue"].astype("float64")

            write_to_s3(results_df, s3_credentials, path, config)

            current_date += timedelta(days=1)
    logger.info("Finished processing conversion data for range.")


@task(name="Setup common flow parameters")
def setup_flow_parameters(
    prefect_snowflake_block: str,
    start_date: str | None = None,
    end_date: str | None = None,
    debug_mode: int = 0,
) -> dict[str, Any]:
    """Set up flow parameters.

    Args:
        prefect_snowflake_block (str): The name of the Snowflake connector block
        start_date (str): The start date for the data to be processed
        end_date (str): The end date for the data to be processed
        debug_mode (int): The debug mode for the flow

    Returns:
        Dict[str, Any]: A dictionary containing the common flow parameters

    """
    logger = get_run_logger()

    config = Config(
        prefect_snowflake_block=prefect_snowflake_block,
        debug_mode=bool(debug_mode),
    )

    today = datetime.now(tz=pytz.timezone(config.timezone)).date()
    yesterday = today - timedelta(days=1)
    seven_days_ago = today - timedelta(days=7)

    timezone = pytz.timezone(config.timezone)

    start = (
        datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=timezone).date()
        if start_date
        else seven_days_ago
    )
    end = (
        datetime.strptime(end_date, "%Y-%m-%d").replace(tzinfo=timezone).date()
        if end_date
        else yesterday
    )

    logger.info("Setting up flow for date range: %s to %s", start, end)

    snowflake_connector = SnowflakeConnector.load(config.prefect_snowflake_block)
    s3_credentials = S3CredentialsBlock.load("adtriba-s3-credentials")

    date_range = DateRange(start_date=start, end_date=end)

    return {
        "config": config,
        "date_range": date_range,
        "snowflake_connector": snowflake_connector,
        "s3_credentials": s3_credentials,
    }


@flow(
    name="Online Conversion Data Flow",
    on_failure=[send_msteams_notification("adtriba", event="failure")],
    on_crashed=[send_msteams_notification("adtriba", event="crash")],
)
def snowflake_to_adtriba_online(  # noqa: PLR0913, D417
    prefect_snowflake_block: str,
    start_date: str | None = None,
    end_date: str | None = None,
    debug_mode: int = 0,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Extract conversion online data from Snowflake and transfer to Adtriba.

    Args:
        prefect_snowflake_block (str): Name of the Snowflake connector block
        start_date (str): Start date in YYYY-MM-DD format. Defaults to yesterday.
        end_date (str): End date in YYYY-MM-DD format. Defaults to yesterday.
        debug_mode (int): Debug mode switch

    """
    logger = get_run_logger()

    params = setup_flow_parameters(
        prefect_snowflake_block,
        start_date,
        end_date,
        debug_mode,
    )

    process_conversion_data_for_date_range(
        ConversionType.ONLINE,
        params["config"],
        params["snowflake_connector"],
        params["s3_credentials"],
        params["date_range"],
    )

    logger.info("Online conversion data processing completed successfully")


@flow(
    name="Offline Conversion Data Flow",
    on_failure=[send_msteams_notification("adtriba", event="failure")],
    on_crashed=[send_msteams_notification("adtriba", event="crash")],
)
def snowflake_to_adtriba_offline(  # noqa: PLR0913, D417
    prefect_snowflake_block: str,
    start_date: str | None = None,
    end_date: str | None = None,
    debug_mode: int = 0,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Extract offline conversion data from Snowflake and transfer to Adtriba.

    Args:
        prefect_snowflake_block (str): Name of the Snowflake connector block
        start_date (str): Start date in YYYY-MM-DD format. Defaults to yesterday.
        end_date (str): End date in YYYY-MM-DD format. Defaults to yesterday.
        debug_mode (int): Debug mode switch

    """
    logger = get_run_logger()

    params = setup_flow_parameters(
        prefect_snowflake_block,
        start_date,
        end_date,
        debug_mode,
    )

    process_conversion_data_for_date_range(
        ConversionType.OFFLINE,
        params["config"],
        params["snowflake_connector"],
        params["s3_credentials"],
        params["date_range"],
    )

    logger.info("Offline conversion data processing completed successfully")


@flow(
    on_failure=[send_msteams_notification("adtriba", event="failure")],
    on_crashed=[send_msteams_notification("adtriba", event="crash")],
)
def snowflake_to_adtriba_all(  # noqa: PLR0913, D417
    prefect_snowflake_block: str,
    start_date: str | None = None,
    end_date: str | None = None,
    debug_mode: int = 0,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Extract offline and online conversion data from Snowflake and send to Adtriba.

    This flow combines online and offline flows into one.

    Args:
        prefect_snowflake_block (str): Name of the Snowflake connector block
        start_date (str): Start date in YYYY-MM-DD format. Defaults to yesterday.
        end_date (str): End date in YYYY-MM-DD format. Defaults to yesterday.
        debug_mode (int): Debug mode switch

    """
    logger = get_run_logger()
    logger.info("Starting complete Adtriba data flow")

    snowflake_to_adtriba_online(
        prefect_snowflake_block=prefect_snowflake_block,
        start_date=start_date,
        end_date=end_date,
        debug_mode=debug_mode,
    )

    snowflake_to_adtriba_offline(
        prefect_snowflake_block=prefect_snowflake_block,
        start_date=start_date,
        end_date=end_date,
        debug_mode=debug_mode,
    )

    logger.info("Complete Adtriba data flow finished successfully")
