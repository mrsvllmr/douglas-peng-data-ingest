"""Config for Snoflake -> Funnel.io connector flow."""


from datetime import date

from pydantic import BaseModel


class Config(BaseModel):
    """Configuration for Snowflake to Funnel data transfer."""

    prefect_snowflake_block: str
    debug_mode: bool
    start_date: date
    timezone: str = "Europe/Berlin"
