from prefect_snowflake.database import SnowflakeConnector, SnowflakeConnection

def get_snowflake_connection(environment: str) -> SnowflakeConnection:
    """
    Establishes a connection to a Snowflake database

    Args:
        environment (str): The environment name, either "DM_DATASHARING_QA", "DM_DATASHARING_PRD", or "DEVELOPMENT"

    Returns:
        object: A connection object for interacting with the Snowflake database

    Raises:
        ValueError: If the provided environment is not supported
    """
    if environment == "DM_DATASHARING_QA":
        connector_block_name = "snowflake-connector-dbt-qa"
    elif environment == "DM_DATASHARING_PRD":
        connector_block_name = "snowflake-connector-dbt-prd"
    elif environment == "DEVELOPMENT":
        connector_block_name = "snowflake-connector-dbt-dev"
    else:
        raise ValueError(f"Unsupported environment: {environment}")

    # Load the SnowflakeConnector block and return the connection
    connector_block = SnowflakeConnector.load(connector_block_name)
    return connector_block.get_connection()
