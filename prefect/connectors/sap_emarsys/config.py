"""Configuration to ingest Google BigQuery tables into Snowflake using Prefect."""

from __future__ import annotations

import os
from datetime import datetime  # noqa: TC003 - required for Pydantic type resolution
from typing import TYPE_CHECKING, Any, Literal

import dlt
from prefect_gcp import GcpCredentials
from prefect_snowflake.database import SnowflakeConnector
from pydantic import BaseModel, ConfigDict, Field

from prefect import get_run_logger

if TYPE_CHECKING:
    from alert import TeamsUserMentions
    from dlt.common.pipeline import TRefreshMode
    from dlt.common.schema.typing import TSchemaContract
    from google.cloud.bigquery import Client as BigQueryClient
else:
    TeamsUserMentions = Any
    TSchemaContract = Any
    TRefreshMode = Any

EMARSYS_CUSTOM_TABLES: list[str] = [
    "automation_programs",
    "contact_list_mapping",
    "customer_id_mappings",
    "Direct_Mail_Campaigns_Optilyz",
    "Direct_Mail_Not_Send",
    "Direct_Mail_Sends",
]


DEFAULT_PROJECT_ID_TENANT_MAPPING: dict[str, str] = {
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
}


class ProjectIDTenantMapping(BaseModel):
    """Mapping of BigQuery project IDs to their respective SAP Emarsys tenant ID."""

    model_config = ConfigDict(extra="ignore")

    mapping: dict[str, str] = Field(
        default_factory=lambda: DEFAULT_PROJECT_ID_TENANT_MAPPING.copy(),
    )


class DltPerformanceConfig(BaseModel):
    """dlt performance tuning settings for extract, normalize and load."""

    model_config = ConfigDict(extra="ignore")

    extract_workers: int = 5
    extract_max_parallel_items: int = 20
    normalize_workers: int = 1
    load_workers: int = 20
    buffer_max_items: int = 5000
    file_max_items: int | None = None
    file_max_bytes: int | None = None
    parquet_chunksize: int = 1000
    use_pyarrow: bool = True
    use_vectorized_scanner: bool = True

    @property
    def read_parquet_kwargs(self) -> dict[str, int | bool]:
        """Return runtime kwargs for dlt read_parquet calls."""
        return {
            "chunksize": self.parquet_chunksize,
            "use_pyarrow": self.use_pyarrow,
        }


class BigQueryExportTable(BaseModel):
    """Configuration for an Emarsys table exported from BigQuery to GCS parquet."""

    model_config = ConfigDict(extra="ignore")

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
    write_disposition: Literal["replace", "append", "merge"]
    cursor_field: str | None = None
    initial_value: datetime | None = None
    end_value: datetime | None = None
    primary_key: str | list[str] | None = None
    cursor_value_format: Literal["datetime", "date"] = "datetime"
    integration_test_file_limit: int = 10
    files_per_page: int = Field(
        default=100,
        description=(
            "Number of GCS files yielded per page by the dlt filesystem resource. "
            "Larger files need a lower value to keep each split loading iteration "
            "within a manageable data volume."
        ),
    )
    split_loading_max_items: int = Field(
        default=10,
        description=(
            "Maximum number of pages (filesystem yields) processed by each "
            "pipeline.run() call when split_incremental_loading is enabled. "
            "Actual files per iteration ≈ files_per_page x split_loading_max_items."
        ),
    )
    emarsys_tenant_id: str | None = None
    project_id: str | None = None
    dataset_schema: str = ""
    file_extension: str = ".snappy.parquet"

    def model_post_init(self, _: object) -> None:
        """Initialize schema based on project_id and emarsys_tenant_id."""
        if self.project_id and self.emarsys_tenant_id:
            self.set_schema()

    def set_schema(self) -> None:
        """Set the schema attribute using project_id and emarsys_tenant_id."""
        error_msg = (
            "Both project_id and emarsys_tenant_id must be set to generate schema"
        )
        if not self.project_id or not self.emarsys_tenant_id:
            raise ValueError(error_msg)

        try:
            emarsys_tenant_abbr = self.project_id.split("-", 2)[2]
            if self.table_name in EMARSYS_CUSTOM_TABLES:
                # Custom tables are managed in the shared editable dataset schema.
                self.dataset_schema = "editable_dataset"
            else:
                # Standard tables remain tenant-scoped to avoid cross-tenant overlap.
                self.dataset_schema = (
                    f"emarsys_{emarsys_tenant_abbr}_{self.emarsys_tenant_id}"
                )
        except IndexError as err:
            error_msg = (
                "Project ID must be in the format 'sap-od-<tenant_abbr>' like "
                "'sap-od-emadglprodde' for German Emarsys tenant."
            )
            raise ValueError(error_msg) from err

    @property
    def table_name_with_emarsys_tenant_id(self) -> str:
        """Return the table name with Emarsys tenant suffix for standard tables."""
        if self.table_name in EMARSYS_CUSTOM_TABLES:
            return self.table_name
        return f"{self.table_name}_{self.emarsys_tenant_id}"

    @property
    def file_glob(self) -> str:
        """Return glob pattern matching exported files."""
        return f"*{self.file_extension}"

    @property
    def fully_qualified_table_name(self) -> str:
        """Return project.schema.table for BigQuery EXPORT DATA statements."""
        if not self.project_id or not self.dataset_schema:
            msg = "project_id and schema must be set to build full table name"
            raise ValueError(msg)

        return (
            f"{self.project_id}.{self.dataset_schema}."
            f"{self.table_name_with_emarsys_tenant_id}"
        )

    def format_cursor_value(
        self,
        cursor_value: str | datetime | None,
    ) -> str | None:
        """Format cursor value for BigQuery WHERE clause."""
        if cursor_value is None:
            return None
        if isinstance(cursor_value, str):
            return cursor_value
        if self.cursor_value_format == "date":
            return cursor_value.strftime("%Y-%m-%d")
        return cursor_value.strftime("%Y-%m-%d %H:%M:%S")

    def build_export_uri(self, bucket: str, run_id: str, env: str) -> str:
        """Build GCS URI used in EXPORT DATA options."""
        bucket_name = bucket.strip("/")
        return (
            f"gs://{bucket_name}/{self.table_name_with_emarsys_tenant_id}/"
            f"{env}/{run_id}/{self.file_glob}"
        )

    def build_export_query(
        self,
        bucket: str,
        run_id: str,
        cursor_value: str | datetime | None,
        env: str = "",
    ) -> str:
        """Build EXPORT DATA statement for the configured table."""
        overwrite = "true" if self.write_disposition == "replace" else "false"
        export_uri = self.build_export_uri(bucket=bucket, run_id=run_id, env=env)
        formatted_cursor = self.format_cursor_value(cursor_value)
        formatted_end_date = self.format_cursor_value(self.end_value)

        where_clause = ""
        if self.cursor_field:
            filters: list[str] = []
            if formatted_cursor:
                filters.append(f"{self.cursor_field} >= '{formatted_cursor}'")
            if formatted_end_date:
                filters.append(f"{self.cursor_field} < '{formatted_end_date}'")
            if filters:
                where_clause = f" WHERE {' AND '.join(filters)}"

        # BigQuery EXPORT uses overwrite=true only for replace-mode exports.
        return (
            f"EXPORT DATA OPTIONS (uri='{export_uri}', format='PARQUET',"  # noqa: S608
            f" compression='SNAPPY', overwrite={overwrite})"
            f" AS (SELECT * FROM `{self.fully_qualified_table_name}`{where_clause})"
        )


class BigQueryExportSource(BaseModel):
    """Configuration for BigQuery EXPORT DATA source parameters."""

    model_config = ConfigDict(extra="ignore")

    project_id: str
    tables: list[BigQueryExportTable]
    bigquery_source_block: str
    schema_contract: TSchemaContract
    gcs_export_bucket: str = ""
    emarsys_tenant_id: ProjectIDTenantMapping = Field(
        default_factory=ProjectIDTenantMapping,
    )
    bigquery_location: str = "EU"

    def model_post_init(self, _: object) -> None:
        """Assign tenant/project/schema values to each configured export table."""
        for table in self.tables:
            table.emarsys_tenant_id = self.emarsys_tenant_id.mapping.get(
                self.project_id,
                None,
            )
            table.project_id = self.project_id
            table.set_schema()

    def get_client(self) -> BigQueryClient:
        """Return an authenticated BigQuery client from the specified Prefect block.

        Returns:
            BigQueryClient instance.

        """
        logger = get_run_logger()
        logger.info(
            "Loading GCP credentials from block: %s",
            self.bigquery_source_block,
        )
        gcp_credentials: GcpCredentials = GcpCredentials.load(
            self.bigquery_source_block,
        )
        return gcp_credentials.get_bigquery_client()

    def get_credentials(self) -> dict[str, Any]:
        """Return GCP credentials from the specified Prefect block as a dictionary.

        Returns:
            Dictionary of GCP credentials.

        """
        logger = get_run_logger()
        logger.info(
            "Loading GCP credentials from block: %s",
            self.bigquery_source_block,
        )
        gcp_credentials: GcpCredentials = GcpCredentials.load(
            self.bigquery_source_block,
        )
        if not gcp_credentials.service_account_info:
            error_msg = "GCP credentials block '%s' must provide service_account_info."
            logger.error(error_msg, self.bigquery_source_block)
            raise ValueError(error_msg % self.bigquery_source_block)

        return gcp_credentials.service_account_info.get_secret_value()


class SnowflakeDestination(BaseModel):
    """Configuration for the Snowflake destination."""

    model_config = ConfigDict(extra="ignore")

    snowflake_destination_block: str

    def set_snowflake_credentials(self) -> None:
        """Create a dictionary of Snowflake credentials."""
        logger = get_run_logger()
        logger.info(
            "Loading Snowflake credentials from Prefect block: %s",
            self.snowflake_destination_block,
        )

        snowflake_connector: Any = SnowflakeConnector.load(
            self.snowflake_destination_block,
        )
        prefix = "DESTINATION__SNOWFLAKE__CREDENTIALS_"
        os.environ[f"{prefix}_HOST"] = snowflake_connector.credentials.account
        os.environ[f"{prefix}_DATABASE"] = snowflake_connector.database
        os.environ[f"{prefix}_SCHEMA"] = snowflake_connector.schema_
        os.environ[f"{prefix}_USERNAME"] = snowflake_connector.credentials.user
        os.environ[f"{prefix}_ROLE"] = snowflake_connector.credentials.role
        os.environ[f"{prefix}_WAREHOUSE"] = snowflake_connector.warehouse

        auth = snowflake_connector.credentials.authenticator
        logger.info("Using Snowflake authenticator: %s", auth)

        if auth == "externalbrowser":
            os.environ[f"{prefix}_AUTHENTICATOR"] = auth
        elif auth == "snowflake":
            os.environ[f"{prefix}_PRIVATE_KEY_PASSPHRASE"] = (
                snowflake_connector.credentials.private_key_passphrase.get_secret_value()
            )
            os.environ[f"{prefix}_PRIVATE_KEY"] = (
                snowflake_connector.credentials.private_key.get_secret_value().decode(
                    "utf-8",
                )
            )
        else:
            error_msg = (
                "Unsupported Snowflake authenticator '%s'. Supported values are "
                "'externalbrowser' and 'snowflake'."
            )
            logger.error(error_msg, auth)
            raise ValueError(error_msg % auth)


class BigqueryEmarsysConfig(BaseModel):
    """Configuration for the BigQuery Emarsys connector."""

    model_config = ConfigDict(extra="ignore")

    pipeline_name: str = "sap_emarsys"
    dataset_name: str = "sap_emarsys"
    env: Literal["DEV", "QA", "PROD"]
    bigquery_config: BigQueryExportSource
    snowflake_config: SnowflakeDestination
    refresh_mode: TRefreshMode | None = None
    dev_mode: bool = False
    integration_test_mode: bool = False
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "ERROR"
    dlt_performance: DltPerformanceConfig = Field(
        default_factory=DltPerformanceConfig,
    )
    delete_completed_jobs: bool = True
    split_incremental_loading: bool = Field(
        default=False,
        description=(
            "When True, files are processed in batches. Each pipeline.run() call "
            "processes at most split_loading_max_items pages of files (each page "
            "contains files_per_page files) and the loop repeats until no new files "
            "remain. Both fields are configured per-table on BigQueryExportTable. "
            "Defaults to False (single pipeline.run() per table)."
        ),
    )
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
        """Return whether the flow runs in production mode."""
        return self.env == "PROD"

    def model_post_init(self, _: object | None = None) -> None:
        """Set dlt configuration parameters after model initialization."""
        if not self.is_prod_env:
            try:
                logger = get_run_logger()
                logger.warning("Non-production environment detected (%s).", self.env)
            except RuntimeError:
                # Accessing config in tests/local setup can happen outside a flow.
                pass

        dlt.config["extract.workers"] = self.dlt_performance.extract_workers
        dlt.config["extract.max_parallel_items"] = (
            self.dlt_performance.extract_max_parallel_items
        )
        dlt.config["normalize.workers"] = self.dlt_performance.normalize_workers
        dlt.config["load.workers"] = self.dlt_performance.load_workers
        dlt.config["data_writer.buffer_max_items"] = (
            self.dlt_performance.buffer_max_items
        )
        if self.dlt_performance.file_max_items is not None:
            dlt.config["data_writer.file_max_items"] = (
                self.dlt_performance.file_max_items
            )
        else:
            dlt.config["data_writer.file_max_items"] = None

        if self.dlt_performance.file_max_bytes is not None:
            dlt.config["data_writer.file_max_bytes"] = (
                self.dlt_performance.file_max_bytes
            )
        else:
            dlt.config["data_writer.file_max_bytes"] = None

        dlt.config["destination.snowflake.use_vectorized_scanner"] = (
            self.dlt_performance.use_vectorized_scanner
        )
        dlt.config["runtime.log_level"] = self.log_level
        dlt.config["normalize.parquet_normalizer.add_dlt_id"] = True
        dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
        dlt.config["load.delete_completed_jobs"] = self.delete_completed_jobs
