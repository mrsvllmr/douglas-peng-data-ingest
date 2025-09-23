"""Config for Snowflake -> Adtriba connector flow."""

from pydantic import BaseModel


class Config(BaseModel):
    """Configuration for Snowflake to Adtriba data transfer."""

    prefect_snowflake_block: str
    debug_mode: bool
    timezone: str = "Europe/Berlin"

    # S3 output paths
    s3_online_path: str = "dwh/backend_conversions/{}.parquet"
    s3_offline_path: str = "offline_conversions/conversions_{}.parquet"
    s3_offline_tracking_path: str = "tracking/{}/{}.parquet"
