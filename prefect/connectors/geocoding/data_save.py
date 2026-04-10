"""Data save utilities for persisting geocoding results to Snowflake."""

from geocoding import Address
from prefect_snowflake.database import SnowflakeConnection


def save_geocoding_results(
    conn: SnowflakeConnection,
    results: list[Address],
    env_info: dict[str, str],
) -> None:
    """Save geocoding results back to a Snowflake database.

    Args:
        conn (object): The database connection object.
        results (list): A list containing geocoding results with latitude and longitude.
        env_info (dict): A dictionary containing database, schema, and table names.

    Raises:
        Exception: If there is an error executing the query.

    """
    database = env_info["database"]
    schema = env_info["schema"]
    table = env_info["table"]

    cursor = conn.cursor()
    for result in results:
        query = f"""
            UPDATE {database}.{schema}.{table}
            SET LATITUDE = {result.lat}, LONGITUDE = {result.lng}
            WHERE COUNTRY_NR = '{result.country_nr}'
              AND COMPANY_NR = '{result.company_nr}'
              AND STORE_NR = '{result.store_nr}'
              AND LATITUDE IS NULL
              AND LONGITUDE IS NULL
        """  # noqa: S608
        cursor.execute(query)
    conn.commit()
