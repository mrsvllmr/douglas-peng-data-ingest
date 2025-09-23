"""Copy Adobe Analytics data feeds from GCS to Snowflake.

This package provides functionality to extract Adobe Analytics data feeds from
Google Cloud Storage, transform them, and load them into Snowflake. The package
includes configuration, schema definitions, and flow implementation.

Example:
    Basic usage of this module looks like:

    ```python
    from prefect.connectors.adobe_analytics_dlt import (
        copy_adobe_analytics_datafeeds_to_snowflake,
    )
    from prefect.connectors.adobe_analytics_dlt.config import AdobeAnalyticsConfig

    config = AdobeAnalyticsConfig(...)
    result = copy_adobe_analytics_datafeeds_to_snowflake(config)
    ```

Attributes:
    None

"""
