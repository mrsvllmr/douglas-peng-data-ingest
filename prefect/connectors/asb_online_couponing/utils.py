"""Utility functions for the ASB Online Couponing connector."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import dlt


def cleanup_pipeline(pipeline: dlt.Pipeline) -> None:
    """Drop all Snowflake objects created by the pipeline.

    Used exclusively in integration test mode to clean up test data after
    the pipeline run completes.

    Args:
        pipeline: The dlt pipeline instance to clean up.

    """
    pipeline.drop()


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
