"""Describes Prefect flow for SEO data to Funnel.io delivery."""


import smtplib
from abc import ABC, abstractmethod
from collections.abc import Callable
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from io import StringIO

import pandas as pd
from config import Config
from models import SmtpCredentialsBlock
from prefect_snowflake import SnowflakeConnector
from snowflake.connector import DictCursor

from prefect import get_run_logger


class BaseFunnelEmailSender(ABC):
    """Base class for sending data to Funnel.io via E-Mail."""

    def __init__(self, config: Config, label: str, query: str) -> None:
        """Initiate the class and set the fields.

        Args:
            config (Config): Main configuration class
            label (str): label for filenames and E-Mail subject
            query (str): sql query for aggregated source data

        """
        self.start_date = config.start_date
        self.config = config
        self._query = query
        self.label = label
        self.logger = get_run_logger()
        self.smtp_credentials = SmtpCredentialsBlock.load("smtp-credentials")

    @property
    def query(self) -> str:
        """Get ready-to-execute formatted query."""
        return f"{self._query.format(start_date=self.start_date)}"

    def extract_data_from_snowflake(
            self, column_format_function: Callable | None=None) -> pd.DataFrame:
        """Extract data from Snowflake."""
        self.logger.info("Retrieving %s data from Snowflake", self.label)

        with SnowflakeConnector.load(self.config.prefect_snowflake_block) as conn:
            if self.config.debug_mode:
                self.logger.info("The query is:\n")
                self.logger.info(self.query)
            results = conn.fetch_all(self.query, cursor_type=DictCursor)

        self.logger.info(
            "Retrieved %d rows for %s from Snowflake",
            len(results), self.label,
        )

        data_df = pd.DataFrame(results)

        # backwards compatibility with old columns format
        if column_format_function is not None:
            data_df.columns = map(column_format_function, data_df.columns)
        return data_df

    @staticmethod
    def convert_df_to_csv(df: pd.DataFrame) -> str:
        """Convert dataframe to CSV file."""
        csv_buffer = StringIO()
        df.to_csv(csv_buffer, index=False, sep="\t")
        return csv_buffer.getvalue()

    def create_email(
            self, receiver: str, subject: str, filename: str,
            csv_content: str) -> MIMEMultipart:
        """Create email body, attach the resulting file."""
        msg = MIMEMultipart()
        msg["From"] = self.smtp_credentials.smtp_sender_email
        msg["To"] = receiver
        msg["Subject"] = subject

        # Attach CSV
        attachment = MIMEBase("application", "octet-stream")
        attachment.set_payload(csv_content.encode())
        encoders.encode_base64(attachment)
        attachment.add_header(
            "Content-Disposition",
            f"attachment; filename={filename}.csv",
        )
        msg.attach(attachment)
        return msg

    def send_email(self, msg: MIMEMultipart) -> None:
        """Send email to configured email address."""
        smtp_password = self.smtp_credentials.smtp_password.get_secret_value()
        smtp_server = self.smtp_credentials.smtp_server
        smtp_port = 587
        self.logger.info(msg["From"])

        with smtplib.SMTP(smtp_server, smtp_port) as server:
            server.starttls()
            server.login(msg["From"], smtp_password)
            server.send_message(msg)

    @abstractmethod
    def send_data(self) -> None:
        """Extract and send data to Funnel.io ."""
        return


class SeoCostsSender(BaseFunnelEmailSender):
    """Sender for SEO Costs data."""

    def send_data(self) -> None:
        """Send transformed data to Funnel via email."""
        seo_data_df = self.extract_data_from_snowflake(str.title)
        csv_content = self.convert_df_to_csv(seo_data_df)

        if self.config.debug_mode:
            self.logger.info(
                "[🚨 DEBUG MODE] Printing the resulting %s DF to the console.",
                self.label,
            )
            self.logger.info(seo_data_df.to_string())
            return

        if seo_data_df.empty:
            self.logger.warning("No %s data found", self.label)
            return

        subject = f"{self.label} Import for {self.start_date} onwards"
        filename = f"{self.label.lower().replace(' ', '_')}_{self.start_date}.csv"
        receiver = self.smtp_credentials.smtp_seo_costs_receiver_email

        msg = self.create_email(
            receiver, subject, filename, csv_content)
        self.send_email(msg)

        self.logger.info(
            "Successfully sent %s data (%d rows) %s onwards to %s",
            self.label,
            len(seo_data_df),
            self.start_date,
            receiver,
        )


class CRMCampaignSender(BaseFunnelEmailSender):
    """Sender for CRM Campaign data."""

    @property
    def crm_channels_mapping(self) -> dict:
        """Return CRM channels mapping: channel to email."""
        return self.smtp_credentials.smtp_crm_receivers_mapping

    def _validate_channels(self, unique_channels: list) -> None:
        self.logger.info(
            "Found %d unique campaign channels: %s",
            len(unique_channels),
            unique_channels,
        )
        mapping = self.crm_channels_mapping

        unmapped_channels = [
            ch for ch in unique_channels
            if ch not in mapping
        ]
        if unmapped_channels:
            msg = (
                f"No email mapping configured for channels: {unmapped_channels}. "
                f"Available mappings: "
                f"{list(mapping.keys())}"
            )
            raise ValueError(msg)

    def send_data(self) -> None:
        """Extract and send data to Funnel.io ."""
        crm_data_df = self.extract_data_from_snowflake(str.lower)
        self.logger.info(crm_data_df.to_string())
        unique_channels = crm_data_df["channel"].unique()
        self._validate_channels(unique_channels)

        self.logger.info(
            "Using channel-specific email mapping: %s",
            self.crm_channels_mapping,
        )

        for channel in unique_channels:
            channel_data_df = crm_data_df[crm_data_df["channel"] == channel].copy()

            if channel_data_df.empty:
                self.logger.warning("No data found for channel: %s", channel)
                continue

            if self.config.debug_mode:
                self.logger.info(
                    "[🚨 DEBUG MODE] Printing the resulting "
                    "%s - %s DF to the console.",
                    self.label, channel,
                )
                self.logger.info(channel_data_df.to_string())
                continue

            csv_content = self.convert_df_to_csv(channel_data_df)
            subject = f"{self.label} Export - {channel} {self.start_date} onwards"
            filename = (
                f"{self.label.replace(' ', '_').lower()}_{channel}"
                "_{self.start_date}.csv"
            )

            msg = self.create_email(
                self.crm_channels_mapping[channel],
                subject, filename, csv_content)
            self.send_email(msg)

            self.logger.info(
                "Successfully sent %s for channel '%s' (%d rows) %s onwards to %s",
                self.label,
                channel,
                len(channel_data_df),
                self.start_date,
                self.crm_channels_mapping[channel],
            )
