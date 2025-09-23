from typing import Self, List

from prefect.blocks.system import Secret
from pydantic import BaseModel, field_validator


class Config(BaseModel):
    """
    Configuration of the Prefect Flow execution to extract reports from Adjust.
    """
    app_tokens: List[str]
    dimensions: List[str]
    metrics: List[str]
    days_to_sync: int
    tablename: str

    @field_validator("app_tokens", mode="before")
    def check_app_tokens(cls, v) -> Self:
        return v.split(',')

    @field_validator("dimensions", mode="before")
    def check_dimensions(cls, v) -> Self:
        return v.split(',')

    @field_validator("metrics", mode="before")
    def check_metrics(cls, v) -> Self:
        return v.split(',')

    @field_validator("days_to_sync", mode="before")
    def check_days_to_sync(cls, v) -> Self:
        return int(v)

    @field_validator("tablename", mode="before")
    def check_tablename(cls, v) -> Self:
        return v.upper()

    @property
    def api_token(self) -> str:
        adjust_api_token = Secret.load("adjust-api-token")
        return adjust_api_token.get()
