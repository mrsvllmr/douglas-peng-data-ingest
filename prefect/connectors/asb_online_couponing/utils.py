"""Utility functions for the ASB Online Couponing connector."""

from __future__ import annotations

from typing import TYPE_CHECKING

from prefect import get_run_logger

if TYPE_CHECKING:
    import dlt


def cleanup_pipeline(pipeline: dlt.Pipeline, *, delete_staging: bool = False) -> None:
    """Drop all Snowflake objects created by the pipeline.

    Used exclusively in integration test mode to clean up test data after
    the pipeline run completes.

    Args:
        pipeline: The dlt pipeline instance to clean up.
        delete_staging: Whether to also delete the staging schema. When True,
            drops both the main schema and the _staging schema.

    """
    logger = get_run_logger()

    with pipeline.sql_client() as client:
        # Drop main schema
        with client.execute_query(
            f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
        ) as cursor:
            result = cursor.fetchone()
            if result:
                logger.info(
                    "Integration test mode is enabled. Dropping schema %s.%s.",
                    client.database_name,
                    client.dataset_name,
                )
                logger.info("%s", result[0])

        # Drop staging schema if requested
        if delete_staging:
            staging_schema = f"{client.dataset_name}_staging"
            with client.execute_query(
                f"DROP SCHEMA IF EXISTS {client.database_name}.{staging_schema}",
            ) as cursor:
                result = cursor.fetchone()
                if result:
                    logger.info(
                        "Dropping staging schema %s.%s.",
                        client.database_name,
                        staging_schema,
                    )
                    logger.info("%s", result[0])


def _to_str(value: object) -> object:
    """Decode bytes to a UTF-8 string; pass other types through unchanged.

    Non-decodable bytes are replaced with the Unicode replacement character
    rather than raising, to avoid dropping entire messages over a single
    unreadable metadata field.

    Args:
        value: Any value. Only bytes instances are decoded; everything else
            is returned as-is.

    Returns:
        A str if value was bytes, otherwise the original value unchanged.

    """
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value
