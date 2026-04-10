"""Pydantic configuration model for the Adjust connector."""

from pydantic import BaseModel, field_validator

from prefect.blocks.system import Secret


class Config(BaseModel):
    """Configuration of the Prefect Flow execution to extract reports from Adjust."""

    app_tokens: list[str]
    dimensions: list[str]
    metrics: list[str]
    days_to_sync: int
    tablename: str

    @field_validator("app_tokens", mode="before")
    @classmethod
    def check_app_tokens(cls, v: str) -> list[str]:
        """Split comma-separated app_tokens string into a list."""
        return v.split(",")

    @field_validator("dimensions", mode="before")
    @classmethod
    def check_dimensions(cls, v: str) -> list[str]:
        """Split comma-separated dimensions string into a list."""
        return v.split(",")

    @field_validator("metrics", mode="before")
    @classmethod
    def check_metrics(cls, v: str) -> list[str]:
        """Split comma-separated metrics string into a list."""
        return v.split(",")

    @field_validator("days_to_sync", mode="before")
    @classmethod
    def check_days_to_sync(cls, v: str) -> int:
        """Convert days_to_sync string to integer."""
        return int(v)

    @field_validator("tablename", mode="before")
    @classmethod
    def check_tablename(cls, v: str) -> str:
        """Normalize tablename to uppercase."""
        return v.upper()

    @property
    def api_token(self) -> str:
        """Load and return the Adjust API token from Prefect secrets."""
        adjust_api_token = Secret.load("adjust-api-token")
        return adjust_api_token.get()
