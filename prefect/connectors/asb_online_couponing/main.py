"""Extract Azure Service Bus Online Couponing messages and load to Snowflake.

This module provides the Prefect flow and tasks for extracting messages from
Azure Service Bus topics for the Incentives OC platform, enriching them with
Service Bus metadata, and loading them into Snowflake via dlt.

The connector uses PEEK_LOCK receive mode with AutoLockRenewer to ensure messages
are safely held during processing. Messages are permanently completed only after a
successful Snowflake load, guaranteeing at-least-once delivery semantics.

Example:
    To run the flow:

    ```python
    from main import copy_asb_online_couponing_to_snowflake
    from config import AsbOnlineCouponingConfig, ServiceBusSource, SnowflakeDestination

    config = AsbOnlineCouponingConfig(...)
    result = copy_asb_online_couponing_to_snowflake(config)
    ```

"""

from __future__ import annotations

from pathlib import Path

import dlt
from alert import send_msteams_notification
from asb import receive_and_load_messages
from config import (
    AsbOnlineCouponingConfig,  # noqa: TC002 — dlt evaluates annotations at runtime
)
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from utils import cleanup_pipeline

from prefect import flow, get_run_logger


@flow(
    name="copy-asb-online-couponing-to-snowflake",
    on_failure=[send_msteams_notification("asb_online_couponing", event="failure")],
    on_crashed=[send_msteams_notification("asb_online_couponing", event="crash")],
)
def copy_asb_online_couponing_to_snowflake(
    config: AsbOnlineCouponingConfig,
) -> LoadInfo | None:
    """Extract messages from Azure Service Bus and load to Snowflake.

    Orchestrates the full ingestion pipeline: sets up credentials, configures
    a dlt pipeline, then delegates message receiving and loading to the
    receive_and_load_messages task.

    Args:
        config: Connector configuration combining Service Bus source and
            Snowflake destination settings.

    Returns:
        LoadInfo with metrics about the Snowflake load, or None if no messages
        were available in the subscription.

    """
    logger = get_run_logger()
    logger.info(
        "Starting ASB Online Couponing ingestion for topic '%s' → table '%s'.",
        config.service_bus_config.topic_name,
        config.table_name,
    )

    config.snowflake_config.set_snowflake_credentials()
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)

    pipeline = dlt.pipeline(
        pipeline_name=f"asb_online_couponing_{config.table_name}",
        destination="snowflake",
        dataset_name=config.dataset_name,
        pipelines_dir=pipelines_dir,
        dev_mode=config.dev_mode,
        progress="log",
    )

    load_info = receive_and_load_messages(pipeline, config)

    logger.info("✅ Messages loaded successfully: %s", str(load_info))

    if config.integration_test_mode:
        cleanup_pipeline(pipeline, delete_staging=True)

    return load_info
