"""Data loading utilities for fetching addresses from Snowflake."""

from geocoding import Address
from prefect_snowflake.database import SnowflakeConnection


def load_addresses(
    conn: SnowflakeConnection,
    env_info: dict[str, str],
) -> list[Address]:
    """Load addresses from a Snowflake table where latitude and longitude are missing.

    Args:
        conn (object): The database connection object.
        env_info (dict): A dictionary containing database, schema, and table names.

    Returns:
        list: A list of Address objects.

    Raises:
        RuntimeError: If there is an error executing the query.

    """
    database = env_info["database"]
    schema = env_info["schema"]
    table = env_info["table"]

    query = f"""
        SELECT COUNTRY_NR, COMPANY_NR, STORE_NR, INFOS
        FROM {database}.{schema}.{table}
        WHERE LATITUDE IS NULL AND LONGITUDE IS NULL
    """  # noqa: S608

    try:
        rows = conn.cursor().execute(query).fetchall()
    except Exception as e:
        msg = "Failed to execute query"
        raise RuntimeError(msg) from e

    return [
        Address(country_nr=row[0], company_nr=row[1], store_nr=row[2], infos=row[3])
        for row in rows
    ]
