from datetime import date
from typing import Literal, Optional, Self
from prefect.blocks.system import Secret

from pydantic import BaseModel, field_validator, model_validator


class Config(BaseModel):
    """Configuration of the Prefect Flow execution to extract Adobe Analytics data feeds
    from Azure Storage to Snowflake.
    """

    feed_name: str
    updated_at_column_name: Optional[str]
    start_date: date
    end_date: Optional[date]
    container_name: str
    prefect_snowflake_block: str
    internal_stage_name: str
    file_format_name: str
    encryption_type: Literal["SNOWFLAKE_SSE", "SNOWFLAKE_FULL"]
    internal_stage_comment: str
    debug_mode: bool

    @model_validator(mode="after")
    def check_dates(self) -> Self:
        end_date = self.end_date
        updated_at_column_name = self.updated_at_column_name

        if (end_date is None) and (updated_at_column_name is None):
            raise ValueError(
                (
                    "Both `updated_at_column_name` and `end_date` are None. Please "
                    "provide a value for one of them."
                )
            )
        elif (end_date is not None) and (updated_at_column_name is not None):
            raise ValueError(
                (
                    f"Both `updated_at_column_name` ({updated_at_column_name}) and "
                    f"`end_date` ({end_date}) have a value. Please provide a value "
                    f"for just one of them."
                )
            )
        else:
            return self

    @field_validator("internal_stage_name")
    def stage_name_must_be_uppercase(cls, v):
        return v.upper()

    @field_validator("file_format_name")
    def file_format_name_must_be_uppercase(cls, v):
        return v.upper()

    @property
    def account_url(self) -> str:
        account_sas_token = Secret.load("azure-adobe-analytics-sas-token")
        return account_sas_token.get()

    @property
    def table_name(self) -> str:
        return self.feed_name.replace(".", "_").upper()
