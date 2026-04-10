"""Snowflake connection configuration for the geocoding connector."""

from prefect_snowflake.database import SnowflakeConnection, SnowflakeConnector


def get_snowflake_connection(environment: str) -> SnowflakeConnection:
    """Establish a connection to a Snowflake database.

    Args:
        environment (str): The environment name, either "DM_DATASHARING_QA",
            "DM_DATASHARING_PRD", or "DEVELOPMENT".

    Returns:
        object: A connection object for interacting with the Snowflake database.

    Raises:
        ValueError: If the provided environment is not supported.

    """
    if environment == "DM_DATASHARING_QA":
        connector_block_name = "snowflake-connector-dbt-qa"
    elif environment == "DM_DATASHARING_PRD":
        connector_block_name = "snowflake-connector-dbt-prd"
    elif environment == "DEVELOPMENT":
        connector_block_name = "snowflake-connector-dbt-dev"
    else:
        msg = f"Unsupported environment: {environment}"
        raise ValueError(msg)

    # Load the SnowflakeConnector block and return the connection
    connector_block = SnowflakeConnector.load(connector_block_name)
    return connector_block.get_connection()
