from prefect import flow
from data_load import load_addresses
from geocoding import process_addresses
from data_save import save_geocoding_results
from config import get_snowflake_connection

def resolve_environment(environment: str) -> dict:
    """
    Resolves the database, schema, and table based on the environment

    Args:
        environment (str): The environment name, either "DM_DATASHARING_QA" or "DM_DATASHARING_PRD"

    Returns:
        dict: A dictionary containing the database, schema, and table names
    """
    if environment == "DM_DATASHARING_QA":
        return {
            "database": "DM_DATASHARING_QA",
            "schema": "ORGANIZATION",
            "table": "DIM_STORE_GEO_COORDINATES",
        }
    elif environment == "DM_DATASHARING_PRD":
        return {
            "database": "DM_DATASHARING_PRD",
            "schema": "ORGANIZATION",
            "table": "DIM_STORE_GEO_COORDINATES",
        }
    elif environment == "DEVELOPMENT":
        return {
            "database": "DEVELOPMENT",
            "schema": "DBT_SCINAR",
            "table": "DIM_STORE_GEO_COORDINATES",
        }
    else:
        raise ValueError(f"Unsupported environment: {environment}")

@flow
def geocoding_pipeline(environment: str, custom_env_info=None):
    """
    Executes the geocoding pipeline.

    Args:
        environment (str): The environment name (ignored if custom_env_info is provided)
        custom_env_info (dict): Optional manual configuration for database, schema, and table

    Returns:
        None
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
