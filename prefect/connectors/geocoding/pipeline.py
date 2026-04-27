"""Prefect flow orchestrating the geocoding pipeline."""

from alert import send_msteams_notification
from config import get_snowflake_connection
from data_load import load_addresses
from data_save import save_geocoding_results
from geocoding import process_addresses

from prefect import flow


def resolve_environment(environment: str) -> dict:
    """Resolve the database, schema, and table based on the environment.

    Args:
        environment (str): The environment name, either "DM_DATASHARING_QA",
            "DM_DATASHARING_PRD", or "DEVELOPMENT".

    Returns:
        dict: A dictionary containing the database, schema, and table names.

    """
    if environment == "DM_DATASHARING_QA":
        return {
            "database": "DM_DATASHARING_QA",
            "schema": "ORGANIZATION",
            "table": "DIM_STORE_GEO_COORDINATES",
        }
    if environment == "DM_DATASHARING_PRD":
        return {
            "database": "DM_DATASHARING_PRD",
            "schema": "ORGANIZATION",
            "table": "DIM_STORE_GEO_COORDINATES",
        }
    if environment == "DEVELOPMENT":
        return {
            "database": "DEVELOPMENT",
            "schema": "DBT_SCINAR",
            "table": "DIM_STORE_GEO_COORDINATES",
        }
    msg = f"Unsupported environment: {environment}"
    raise ValueError(msg)


@flow(
    on_failure=[send_msteams_notification("geocoding", event="failure")],
    on_crashed=[send_msteams_notification("geocoding", event="crash")],
)
def geocoding_pipeline(  # noqa: D417
    environment: str,
    custom_env_info: dict | None = None,
    teams_webhook_url: str = "",  # noqa: ARG001
    teams_user_mentions: list[dict[str, str]] | None = None,  # noqa: ARG001
) -> None:
    """Execute the geocoding pipeline.

    Args:
        environment (str): The environment name (ignored if custom_env_info is
            provided).
        custom_env_info (dict): Optional manual configuration for database, schema,
            and table.

    """
    # Use custom environment info if provided, otherwise resolve from environment
    env_info = custom_env_info or resolve_environment(environment)

    # Connection to Snowflake
    with get_snowflake_connection(environment) as conn:
        # Load addresses from the database
        addresses = load_addresses(conn, env_info)
        # Process addresses using the geocoding API
        results = process_addresses(addresses)
        # Save results
        save_geocoding_results(conn, results, env_info)
