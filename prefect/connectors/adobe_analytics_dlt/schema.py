"""Define the schemas for various Adobe Analytics data feeds.

This module contains column definitions for Adobe Analytics data feeds.
These schema definitions are used to properly parse and type the TSV files
extracted from the Adobe Analytics data feeds.

Example:
    To use these schemas in a data pipeline:

    ```python
    from schema import browser_type_columns, data_files_columns

    # Create PyArrow schema from column definitions
    browser_schema = create_pyarrow_schema(browser_type_columns)
    ```

Attributes:
    browser_type_columns (list[TColumnSchema]): Column definitions for
        browser type lookup.
    browser_columns (list[TColumnSchema]): Column definitions for browser lookup.
    color_depth_columns (list[TColumnSchema]): Column definitions for
        color depth lookup.
    connection_type_columns (list[TColumnSchema]): Column definitions for
        connection type lookup.
    country_columns (list[TColumnSchema]): Column definitions for country lookup.
    event_columns (list[TColumnSchema]): Column definitions for event lookup.
    javascript_version_columns (list[TColumnSchema]): Column definitions for
        JavaScript version lookup.
    languages_columns (list[TColumnSchema]): Column definitions for languages lookup.
    operating_systems_columns (list[TColumnSchema]): Column definitions for
        operating systems lookup.
    plugins_columns (list[TColumnSchema]): Column definitions for plugins lookup.
    referrer_type_columns (list[TColumnSchema]): Column definitions for
        referrer type lookup.
    resolution_columns (list[TColumnSchema]): Column definitions for resolution lookup.
    search_engines_columns (list[TColumnSchema]): Column definitions for
        search engines lookup.

"""

import pyarrow as pa
from dlt.common.schema.typing import TColumnSchema

browser_type_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "browser_type", "data_type": "text"},
]

browser_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "browser", "data_type": "text"},
]

color_depth_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "color_depth", "data_type": "text"},
]

connection_type_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "connection_type", "data_type": "text"},
]

country_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "country", "data_type": "text"},
]

event_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "event", "data_type": "text"},
]

javascript_version_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "javascript_version", "data_type": "text"},
]

languages_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "languages", "data_type": "text"},
]

operating_systems_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "operating_systems", "data_type": "text"},
]

plugins_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "plugins", "data_type": "text"},
]

referrer_type_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "referrer_type", "data_type": "text"},
    {"name": "source", "data_type": "text"},
]

resolution_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "resolution", "data_type": "text"},
]

search_engines_columns: list[TColumnSchema] = [
    {"name": "id", "data_type": "bigint"},
    {"name": "search_engines", "data_type": "text"},
]

column_headers_columns: list[TColumnSchema] = [
    {"name": "column_headers", "data_type": "text"},
]


def extract_column_names(columns: list[TColumnSchema]) -> list[str]:
    """Extract all values with the key 'name' from the columns list.

    Args:
        columns (list[TColumnSchema]): List of column schemas.

    Returns:
        list[str]: List of column names.

    """
    return [
        column["name"]
        for column in columns
        if "name" in column and column["name"] is not None
    ]


def create_pyarrow_schema(fields: list[TColumnSchema]) -> pa.Schema:
    """Create a PyArrow schema from a list of columns.

    Given a list of dictionaries with  `name` and `data_type` keys and returns a PyArrow
    schema where all fields are of type string.

    Args:
        fields (list[TColumnSchema]): List of dicts, each with 'name' and 'data_type'.

    Returns:
        pa.Schema: PyArrow schema with all fields as string type.

    """
    return pa.schema(
        [(field["name"], pa.string()) for field in fields if "name" in field],
    )


def get_columns(file_name: str) -> list[TColumnSchema]:
    """Get column names for the specified file name.

    Args:
        file_name (str): The name of the file to retrieve columns for

    Returns:
        list[TColumnSchema]: The list of column schemas for the specified file

    Raises:
        KeyError: If the file name doesn't exist

    """
    column_schemas: dict[str, list[TColumnSchema]] = {
        "browser_type.tsv": browser_type_columns,
        "browser.tsv": browser_columns,
        "color_depth.tsv": color_depth_columns,
        "connection_type.tsv": connection_type_columns,
        "country.tsv": country_columns,
        "event.tsv": event_columns,
        "javascript_version.tsv": javascript_version_columns,
        "languages.tsv": languages_columns,
        "operating_systems.tsv": operating_systems_columns,
        "plugins.tsv": plugins_columns,
        "referrer_type.tsv": referrer_type_columns,
        "resolution.tsv": resolution_columns,
        "search_engines.tsv": search_engines_columns,
        "column_headers.tsv": column_headers_columns,
    }

    return column_schemas[file_name]
