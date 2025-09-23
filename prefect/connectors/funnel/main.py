"""Describes Prefect flow for SEO data to Funnel.io delivery."""


import smtplib
import sys
from datetime import date, datetime
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from io import StringIO
from pathlib import Path

import pandas as pd
import pytz
from blocks import SmtpCredentialsBlock
from config import Config
from prefect_snowflake import SnowflakeConnector
from queries import SEO_COSTS_QUERY

from prefect import flow, get_run_logger, task

sys.path.append(Path(__file__).parents[1])


@task(name="Extract SEO Costs from Snowflake")
def extract_data_from_snowflake(
        config: Config, start_date: date) -> pd.DataFrame:
    """Extract and transforms data from Snowflake for Funnel import."""
    logger = get_run_logger()

    with SnowflakeConnector.load(config.prefect_snowflake_block) as conn:
        # Use correct database and schema depends on the environment
        database = conn.database
        schema = conn.schema_

        query = SEO_COSTS_QUERY.format(
            database=database,
            schema=schema,
            start_date=start_date,
        )
        if config.debug_mode:
            logger.info("The query is:\n")
            logger.info(query)
        results = conn.fetch_all(query)

    columns = [
        "Brand", "Country", "Date",
        "Channel", "Currency", "Cost",
        "YearMonth", "Year", "Month",
    ]
    seo_data_df = pd.DataFrame.from_records(results, columns=columns)
    logger.info(
        "Retrieved %d rows from Snowflake SEO costs date %s",
        len(seo_data_df), start_date,
    )
    return seo_data_df


def convert_df_to_csv(seo_data_df: pd.DataFrame) -> str:
    """Convert dataframe to CSV file."""
    csv_buffer = StringIO()
    seo_data_df.to_csv(csv_buffer, index=False, sep="\t")
    return csv_buffer.getvalue()


def create_email(
        credentials: SmtpCredentialsBlock,
        csv_content: bytes, start_date: date) -> MIMEMultipart:
    """Create email body, attach the resulting file."""
    msg = MIMEMultipart()
    msg["From"] = credentials.smtp_sender_email
    msg["To"] = credentials.smtp_receiver_email
    msg["Subject"] = f"SEO Cost Data Import for {start_date} onwards"

    # Attach CSV
    attachment = MIMEBase("application", "octet-stream")
    attachment.set_payload(csv_content.encode())
    encoders.encode_base64(attachment)
    attachment.add_header(
        "Content-Disposition",
        f"attachment; filename=seo_costs_{start_date}.csv",
    )
    msg.attach(attachment)
    return msg


def send_email(credentials: SmtpCredentialsBlock, msg: MIMEMultipart) -> None:
    """Send email to configured email address."""
    smtp_password = credentials.smtp_password.get_secret_value()
    smtp_server = credentials.smtp_server
    smtp_port = 587

    with smtplib.SMTP(smtp_server, smtp_port) as server:
        server.starttls()
        server.login(msg["From"], smtp_password)
        server.send_message(msg)


@task(name="Send Data to Funnel")
def send_to_funnel(
        config: Config, seo_data_df: pd.DataFrame, start_date: date) -> None:
    """Send transformed data to Funnel via email."""
    logger = get_run_logger()

    if config.debug_mode:
        logger.info(
            "[🚨 DEBUG MODE] Printing the resulting DF to the console.",
        )
        logger.info(seo_data_df.to_string())
        return

    smtp_credentials = SmtpCredentialsBlock.load("smtp-credentials")
    csv_content = convert_df_to_csv(seo_data_df)
    msg = create_email(smtp_credentials, csv_content, start_date)
    send_email(smtp_credentials, msg)

    logger.info(
        "Successfully sent data to Funnel at %s",
        smtp_credentials.smtp_receiver_email,
    )


@flow
def snowflake_to_funnel(
    prefect_snowflake_block: str,
    debug_mode: int = 0,
) -> None:
    """Extract SEO cost data from Snowflake and send it to Funnel via email.

    Args:
        prefect_snowflake_block (str): Name of the Snowflake connection block
        debug_mode (bool): Debug mode switch

    """
    config = Config(
        prefect_snowflake_block=prefect_snowflake_block,
        debug_mode=bool(debug_mode),
    )

    # always send all the estimated data >= date of the run
    start_date = datetime.now(tz=pytz.timezone(config.timezone)).date()

    seo_data_df = extract_data_from_snowflake(
        config=config, start_date=start_date)
    send_to_funnel(
        config=config, seo_data_df=seo_data_df, start_date=start_date)
