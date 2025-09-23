"""Configuration to ingest message broker messages in Prefect."""

from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, field_validator


@dataclass
class CopyIntoConfig:
    """Configuration for Snowflake `COPY INTO` command."""

    MATCH_BY_COLUMN_NAME: Literal["CASE_SENSITIVE", "CASE_INSENSITIVE", "NONE"] = (
        "CASE_INSENSITIVE"
    )
    ON_ERROR: Literal["CONTINUE", "SKIP_FILE", "ABORT_STATEMENT"] = "ABORT_STATEMENT"
    LOAD_UNCERTAIN_FILES: Literal["TRUE", "FALSE"] = "FALSE"
    RETURN_FAILED_ONLY: Literal["TRUE", "FALSE"] = "FALSE"
    PURGE: Literal["TRUE", "FALSE"] = "FALSE"
    FORCE: Literal["TRUE", "FALSE"] = "FALSE"


class MessageBrokerConfig(BaseModel):
    """Configuration to ingest message broker messages from GCS to Snowflake.

    Configuration of the Prefect Flow execution to extract message broker messages
    data stored in Google Cloud Storage (GCS) to Snowflake.
    """

    table_name: str
    message_path: Literal[
        "PurchaseMappings",
        "Profiles",
        "Cards",
        "Cancellations",
        "Aggregations",
        "Customers",
        "TestResults",
        "SmcInteractions",
        "SmcCampaigns",
        "Members",
    ]
    storage_integration: str
    external_stage: str
    file_format: str
    gcs_bucket_name: str
    prefect_snowflake_block: str
    is_integration_test: bool
    copy_into_options: CopyIntoConfig

    @field_validator("file_format")
    @classmethod
    def file_format_must_be_uppercase(cls, value: str) -> str:
        """File format must be uppercase."""
        return value.upper()

    @field_validator("external_stage")
    @classmethod
    def external_stage_must_be_uppercase(cls, value: str) -> str:
        """External stage must be uppercase."""
        return value.upper()
