"""Extract Epay SFTP CSV files and load to Snowflake via dlt.

This module provides the Prefect flow and tasks for connecting to the Epay
SFTP server, downloading new CSV report files incrementally, and loading
them into Snowflake using dlt.

Example:
    To run the flow locally::

        from main import epay_to_snowflake
        from config import EpayConfig, SnowflakeDestination

        epay_to_snowflake(config=EpayConfig(
            env="DEV",
            snowflake_config=SnowflakeDestination(
                snowflake_destination_block="snowflake-epay-connector-qa",
            ),
        ))

"""

import socket
from collections.abc import Generator, Iterator
from datetime import datetime
from pathlib import Path
from typing import Any

import dlt
from alert import send_msteams_notification
from client import connect_sftp
from config import EpayConfig, SnowflakeDestination
from dlt import Pipeline
from dlt.common.pipeline import LoadInfo, get_dlt_pipelines_dir
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.sources import DltResource, TDataItems
from utils import read_csv_files

from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.cache_policies import NO_CACHE
from prefect.exceptions import PrefectException

_DEFAULT_CONFIG = EpayConfig(
    env="DEV",
    snowflake_config=SnowflakeDestination(
        snowflake_destination_block="snowflake-epay-connector-qa",
    ),
)

_FILE_LAST_MODIFIED_INCREMENTAL = dlt.sources.incremental(
    "file_last_modified",
    initial_value=None,
)


@task(cache_policy=NO_CACHE)
def check_host_reachable(host: str, port: int = 22, timeout: int = 10) -> None:
    """Verify that the SFTP host is reachable on the given port.

    Args:
        host: Hostname or IP address to probe.
        port: TCP port to probe. Defaults to 22.
        timeout: Connection timeout in seconds. Defaults to 10.

    Raises:
        RuntimeError: If the host is not reachable within the timeout.

    """
    run_logger = get_run_logger()
    run_logger.info("Checking reachability of %s:%d ...", host, port)
    try:
        with socket.create_connection((host, port), timeout=timeout):
            run_logger.info("Host %s:%d is reachable.", host, port)
    except (TimeoutError, OSError) as e:
        msg = f"Host {host}:{port} is not reachable: {e}"
        raise RuntimeError(msg) from e


@task(name="Create dlt source for Epay SFTP")
@dlt.source(max_table_nesting=0)
def epay_source(config: EpayConfig) -> Generator[DltResource, None, None]:
    """Create a dlt source that yields an incremental resource for Epay CSV files.

    The SFTP connection is opened lazily inside the resource generator so
    that it is alive exactly while dlt iterates the data during pipeline.run().

    Args:
        config: Connector configuration including SFTP and pipeline settings.

    Yields:
        DltResource: The ``transaction_report`` resource.

    """
    logger = get_run_logger()
    resource_name = (
        f"transaction_report_{config.country.lower()}"
        if config.country
        else "transaction_report"
    )

    @dlt.resource(name=resource_name, write_disposition=config.write_disposition)
    def epay_files(
        last_modified: dlt.sources.incremental[
            datetime
        ] = _FILE_LAST_MODIFIED_INCREMENTAL,
    ) -> Iterator[TDataItems]:
        ssh, sftp = connect_sftp(port=config.port)
        try:
            yield from read_csv_files(
                sftp,
                config.path,
                last_modified.last_value,
                config.end_value,
                config.country,
            )
        finally:
            sftp.close()
            ssh.close()

    try:
        resource_state = dlt.current.source_state(
            source_state_key=config.pipeline_name,
        )["resources"][resource_name]
    except KeyError:
        resource_state = {}

    if not resource_state.get("incremental"):
        logger.info("%s: initial run (state is empty).", resource_name)
    elif config.refresh_mode:
        logger.info("%s: refresh mode (%s).", resource_name, config.refresh_mode)
    else:
        logger.info(
            "%s: incremental update from %s.",
            resource_name,
            resource_state["incremental"]["file_last_modified"]["last_value"],
        )

    resource = epay_files
    if not resource_state.get("incremental") or config.refresh_mode:
        resource = resource.apply_hints(
            incremental=dlt.sources.incremental(
                cursor_path="file_last_modified",
                initial_value=config.initial_value,
            ),
        )

    if not config.is_prod_env and config.sample_size:
        resource = resource.add_limit(config.sample_size)

    yield resource


@task(
    name="Load-Epay-reports",
    description="Loads Epay CSV reports to Snowflake via dlt.",
    cache_policy=NO_CACHE,
)
def run_pipeline(
    pipeline: Pipeline,
    resource: DltResource,
    config: EpayConfig,
) -> LoadInfo:
    """Run the dlt pipeline for a single resource.

    Args:
        pipeline: The dlt pipeline instance to run.
        resource: The dlt resource to load.
        config: Connector configuration.

    Returns:
        LoadInfo: Metrics about the load operation.

    """
    pipeline_args: dict[str, Any] = {
        "data": resource,
        "refresh": config.refresh_mode,
        "schema_contract": {
            "tables": "evolve",
            "columns": "freeze",
            "data_type": "freeze",
        },
        "loader_file_format": "parquet",
    }
    return pipeline.run(**pipeline_args)


@flow(
    name="epay-to-snowflake",
    log_prints=True,
    on_failure=[send_msteams_notification("epay", event="failure")],
    on_crashed=[send_msteams_notification("epay", event="crash")],
)
def epay_to_snowflake(config: EpayConfig = _DEFAULT_CONFIG) -> None:
    """Fetch new CSV files from the Epay SFTP server and load them to Snowflake.

    Args:
        config: Connector configuration. Defaults to _DEFAULT_CONFIG.

    """
    logger = get_run_logger()
    host = Secret.load("epay-remote-host").get()
    check_host_reachable(host, port=config.port, timeout=config.connect_timeout)

    config.snowflake_config.set_snowflake_credentials()
    pipelines_dir = str(Path(get_dlt_pipelines_dir()) / config.env)
    logger.info("Pipelines directory: %s", pipelines_dir)

    pipeline = dlt.pipeline(
        pipeline_name=config.pipeline_name,
        destination="snowflake",
        dataset_name=config.dataset_name,
        pipelines_dir=pipelines_dir,
        dev_mode=config.dev_mode,
        progress="log",
    )
    pipeline.sync_destination()

    source = epay_source(config)
    failed_resources = []

    for res_name, res_obj in source.resources.items():
        try:
            info = run_pipeline(pipeline, res_obj, config)
            logger.info(info)
            logger.info("✅ Loaded resource: %s", res_name)
        except PipelineStepFailed:
            failed_resources.append(res_name)
            logger.exception("❌ Failed to load resource: %s", res_name)

    if config.integration_test_mode:
        logger.info("Integration test mode: dropping schema.")
        with (
            pipeline.sql_client() as client,
            client.execute_query(
                f"DROP SCHEMA IF EXISTS {client.database_name}.{client.dataset_name}",
            ) as cursor,
        ):
            result = cursor.fetchone()
            if result:
                logger.info("%s", result[0])

    if failed_resources:
        msg = (
            f"❌ Flow completed with {len(failed_resources)} failed resource(s): "
            f"{', '.join(failed_resources)}"
        )
        raise PrefectException(msg)
