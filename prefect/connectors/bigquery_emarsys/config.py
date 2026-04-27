"""Configuration to ingest Google BigQuery tables into Snowflake using Prefect."""

import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Literal

import dlt
from alert import TeamsUserMentions
from dlt.common.schema.typing import TSchemaContract
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, Field

from prefect import get_run_logger

EMARSYS_CUSTOM_TABLES: list[str] = [
    "automation_programs",
    "contact_list_mapping",
    "customer_id_mappings",
    "Direct_Mail_Campaigns_Optilyz",
    "Direct_Mail_Not_Send",
    "Direct_Mail_Sends",
]


@dataclass
class ProjectIDTenantMapping:
    """Mapping of BigQuery project IDs to their respective SAP Emarsys tenant ID."""

    mapping: dict[str, str] = field(
        default_factory=lambda: {
            "sap-od-emadglprodde": "790603410",
            "sap-od-emadglprodfr": "790329607",
            "sap-od-emadglprodat": "1036834906",
            "sap-od-emadglprodpl": "790056135",
            "sap-od-emadglprodit": "790581419",
            "sap-od-emadglprodsk": "790569522",
            "sap-od-emadglprodcz": "790843775",
            "sap-od-emadglprodbe": "790482433",
            "sap-od-emadglprodch": "790438104",
            "sap-od-emadglprodes": "788772915",
            "sap-od-emadglprodlt": "788160127",
            "sap-od-emadglprodnl": "790373361",
            "sap-od-emadglprodhu": "788699232",
            "sap-od-emadglprodro": "1179499317",
        },
    )


mapping = ProjectIDTenantMapping()


@dataclass
class BigQueryTable:
    """Configuration for the individual Emarsys table in Google BigQuery."""

    table_name: Literal[
        # Emarsys custom tables
        "automation_programs",
        "contact_list_mapping",
        "customer_id_mappings",
        "Direct_Mail_Campaigns_Optilyz",
        "Direct_Mail_Not_Send",
        "Direct_Mail_Sends",
        # Emarsys standard tables (needs suffix)
        "automation_node_executions",
        "client_snapshots",
        "client_updates",
        "contents",
        "email_bounces",
        "email_campaign_categories",
        "email_campaigns",
        "email_campaigns_v2",
        "email_cancels",
        "email_clicks",
        "email_complaints",
        "email_opens",
        "email_sends",
        "email_unsubscribes",
        "engagement_events",
        "external_events",
        "inapp_audience_changes",
        "inapp_campaigns",
        "inapp_clicks",
        "inapp_views",
        "inbox_campaigns",
        "inbox_campaigns_v2",
        "inbox_not_sends",
        "inbox_sends",
        "inbox_tag_changes",
        "push_campaigns",
        "push_campaigns_v2",
        "push_custom_events",
        "push_not_sends",
        "push_opens",
        "push_sends",
        "revenue_attribution",
        "session_categories",
        "session_purchases",
        "session_views",
        "sessions",
        "si_contacts",
        "si_purchases",
        "sms_campaigns",
        "sms_clicks",
        "sms_send_reports",
        "sms_sends",
        "sms_unsubscribes",
        "wallet_campaigns",
        "wallet_passes",
        "web_push_campaigns",
        "web_push_campaigns_v2",
        "web_push_clicks",
        "web_push_custom_events",
        "web_push_not_sends",
        "web_push_sends",
    ]
    write_disposition: Literal["replace", "append"]
    cursor_field: str | None = None
    initial_value: datetime | None = None
    end_value: datetime | None = None
    is_high_cardinality_cursor: bool = False
    use_time_window: bool = False
    time_window_size_days: int = 30
    table_backend: Literal["pyarrow", "sqlalchemy"] = "pyarrow"
    emarsys_tenant_id: str | None = field(default=None)
    project_id: str | None = field(default=None)
    schema: str = field(init=False)

    def __post_init__(self) -> None:
        """Initialize schema based on `project_id` and `emarsys_tenant_id`."""
        if self.project_id and self.emarsys_tenant_id:
            self.set_schema()

    def set_schema(self) -> None:
        """Set the schema attribute using `project_id` and `emarsys_tenant_id`."""
        error_msg = (
            "Both project_id and emarsys_tenant_id must be set to generate schema"
        )
        if not self.project_id or not self.emarsys_tenant_id:
            raise ValueError(error_msg)
        try:
            emarsys_tenant_abbr = self.project_id.split("-", 2)[2]
            if self.table_name in EMARSYS_CUSTOM_TABLES:
                self.schema = "editable_dataset"
            else:
                self.schema = f"emarsys_{emarsys_tenant_abbr}_{self.emarsys_tenant_id}"
        except IndexError as err:
            error_msg = (
                "Project ID must be in the format 'sap-od-<tenant_abbr>' like "
                "'sap-od-emadglprodde' for German Emarsys tenant."
            )
            raise ValueError(error_msg) from err

    @property
    def table_name_with_emarsys_tenant_id(self) -> str:
        """Return the table name with the Emarsys tenant ID appended.

        If it's a custom table, the tenant ID will not be included.
        """
        if self.table_name in EMARSYS_CUSTOM_TABLES:
            return self.table_name
        return f"{self.table_name}_{self.emarsys_tenant_id}"

    @property
    def get_initial_value(self) -> str | datetime | None:
        """Return `initial_value` formatted as 'YYYY-MM-DD' for `contact_list_mapping`.

        For 'contact_list_mapping' tables, datetime objects are converted to
        strings in the format 'YYYY-MM-DD'. For all other tables, the original
        value is returned.
        """
        if self.table_name == "contact_list_mapping" and isinstance(
            self.initial_value,
            datetime,
        ):
            return self.initial_value.strftime("%Y-%m-%d")
        return self.initial_value

    @property
    def get_end_value(self) -> str | datetime | None:
        """Return `end_value` formatted as 'YYYY-MM-DD' for `contact_list_mapping`.

        For 'contact_list_mapping' tables, datetime objects are converted to
        strings in the format 'YYYY-MM-DD'. For all other tables, the original
        value is returned.
        """
        if self.table_name == "contact_list_mapping" and isinstance(
            self.end_value,
            datetime,
        ):
            return self.end_value.strftime("%Y-%m-%d")
        return self.end_value

    def calculate_time_window(
        self,
        current_window_start: datetime,
    ) -> tuple[datetime, datetime]:
        """Calculate the start and end times for the current time window.

        Args:
            current_window_start: The start time for the current window.

        Returns:
            tuple: A tuple containing (window_start, window_end) datetimes.

        """
        window_start = current_window_start
        window_end = window_start + timedelta(days=self.time_window_size_days)

        # If we have an end_value and the calculated window_end exceeds it,
        # cap the window_end at the end_value
        if self.end_value and window_end > self.end_value:
            window_end = self.end_value

        return window_start, window_end

    def handle_date_input(self, incremental_date: datetime) -> str | datetime:
        """Return a date formatted as 'YYYY-MM-DD' for `contact_list_mapping`.

        For 'contact_list_mapping' tables, datetime objects are converted to
        strings in the format 'YYYY-MM-DD'. For all other tables, the original
        value is returned.
        """
        if self.table_name == "contact_list_mapping":
            return incremental_date.strftime("%Y-%m-%d")
        return incremental_date


@dataclass
class BigQuerySource:
    """Configuration for the Google BigQuery source."""

    project_id: str
    tables: list[BigQueryTable]
    bigquery_source_block: str
    schema_contract: TSchemaContract
    emarsys_tenant_id: ProjectIDTenantMapping = field(default_factory=lambda: mapping)

    def __post_init__(self) -> None:
        """Set the Emarsys tenant ID, BigQuery project ID and schema for each table."""
        for table in self.tables:
            table.emarsys_tenant_id = self.emarsys_tenant_id.mapping.get(
                self.project_id,
                None,
            )
            table.project_id = self.project_id
            table.set_schema()


@dataclass
class SnowflakeDestination:
    """Configuration for the Snowflake destination."""

    snowflake_destination_block: str

    def set_snowflake_credentials(self) -> None:
        """Create a dictionary of Snowflake credentials."""
        logger = get_run_logger()
        logger.info(
            "Loading Snowflake credentials from Prefect block: %s",
            self.snowflake_destination_block,
        )

        self.snowflake_connector = SnowflakeConnector.load(
            self.snowflake_destination_block,
        )
        prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
        os.environ[f"{prefix}_HOST"] = self.snowflake_connector.credentials.account
        os.environ[f"{prefix}_DATABASE"] = self.snowflake_connector.database
        os.environ[f"{prefix}_SCHEMA"] = self.snowflake_connector.schema_
        os.environ[f"{prefix}_USERNAME"] = self.snowflake_connector.credentials.user
        os.environ[f"{prefix}_ROLE"] = self.snowflake_connector.credentials.role
        os.environ[f"{prefix}_WAREHOUSE"] = self.snowflake_connector.warehouse

        auth = self.snowflake_connector.credentials.authenticator
        logger.info("Using Snowflake authenticator: %s", auth)

        if auth == "externalbrowser":
            os.environ[f"{prefix}_AUTHENTICATOR"] = auth
        elif auth == "snowflake":
            os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
                self.snowflake_connector.credentials.private_key_passphrase.get_secret_value()
            )
            os.environ[f"{prefix}_PRIVATE_KEY"] = (
                self.snowflake_connector.credentials.private_key.get_secret_value().decode(
                    "utf-8",
                )
            )
        else:
            logger.error("Unsupported Snowflake authenticator: %s", auth)


class BigqueryEmarsysConfig(BaseModel):
    """Configuration for the BigQuery Emarsys connector."""

    pipeline_name: str = "bigquery_emarsys"
    dataset_name: str = "bigquery_emarsys"
    env: Literal["DEV", "QA", "PROD"]
    bigquery_config: BigQuerySource
    snowflake_config: SnowflakeDestination
    refresh_mode: Literal["drop_data", "drop_resources"] | None
    dev_mode: bool = False
    integration_test_mode: bool = False
    sample_size: int | None = 5
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    buffer_max_items: int = 50000
    file_max_bytes: int = 128000000  # 128 MB
    chunk_size: int = 50000
    delete_completed_jobs: bool = True
    teams_webhook_url: str = Field(
        default="",
        description=(
            "Incoming Webhook URL for Teams failure alert channel. "
            "If empty, no alert is sent."
        ),
    )
    teams_user_mentions: list[TeamsUserMentions] = Field(
        default_factory=list,
        description="List of users to mention in the failure alert.",
    )

    @property
    def is_prod_env(self) -> bool:
        """Check if the environment is production.

        Returns:
            bool: True if environment is PROD, False if environment is DEV or QA.

        """
        is_prod = self.env not in ["DEV", "QA"]
        if not is_prod:
            logger = get_run_logger()
            logger.warning(
                "Non-production environment detected (%s). "
                "Multiple of %s table chunks will be loaded.",
                self.env,
                self.sample_size,
            )
        return is_prod

    def model_post_init(self, context: None) -> None:  # noqa: ARG002
        """Set `dlt` configuration parameters after model initialization."""
        dlt.config["runtime.log_level"] = self.log_level
        dlt.config["data_writer.buffer_max_items"] = self.buffer_max_items
        dlt.config["data_writer.file_max_bytes"] = self.file_max_bytes
        dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
        dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs
