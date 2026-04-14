"""Configuration for Prefect Flow to extract data from Snowflake to Azure Blob."""
from typing import Any

from pydantic import BaseModel

from prefect.blocks.system import Secret


class Config(BaseModel):
    """Configuration for Prefect Flow to extract data from Snowflake to Azure Blob."""

    prefect_snowflake_block: str
    source_database: str
    source_schema: str
    source_table: str
    target_environment: str
    header: list[str] | None
    file_name: str
    file_path: str
    threshold: int
    debug_mode: bool
    query_filter: str = ""

    @property
    def account_url(self) -> dict[str, Any]:
        """Return azure blob sas depending on given environment variable."""
        match self.target_environment.lower():
            case "s1":
                account_sas_token = Secret.load("azure-snowflake-export-s1-sas-token")
            case "p1":
                account_sas_token = Secret.load("azure-snowflake-export-p1-sas-token")
            case _:
                account_sas_token = Secret.load("azure-snowflake-export-s1-sas-token")
        return account_sas_token.get()
