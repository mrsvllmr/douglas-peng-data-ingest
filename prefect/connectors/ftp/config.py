from datetime import date
from typing import Literal, Optional
from prefect.blocks.system import Secret
from prefect_snowflake.database import SnowflakeConnector

from pydantic import BaseModel, field_validator, model_validator

class Config(BaseModel):
    """Configuration of the Prefect Flow execution to extract FTP data feeds
    from FTP Server to Snowflake.
    """

    feed_name: str
    target_table: str
    start_date: date
    end_date: Optional[date] = None
    prefect_snowflake_block: str
    internal_stage_name: str
    file_format_name: str
    encryption_type: Literal["SNOWFLAKE_SSE", "SNOWFLAKE_FULL"]
    internal_stage_comment: str
    debug_mode: bool
    relevant_country: Literal["BOTH", "IT", "ES"]
    updated_at_column_name: str
