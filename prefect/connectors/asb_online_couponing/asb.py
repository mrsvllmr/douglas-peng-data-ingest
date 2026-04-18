"""Azure Service Bus receive, complete, and load helpers.

This module contains all Azure Service Bus plumbing: draining messages from a
subscription, completing them after a successful Snowflake load, the dlt source
definition, and the Prefect task that ties them together. Keeping this logic
separate from the flow entry point (main.py) makes every piece independently
testable without a live Prefect flow context.
"""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING

import dlt
from azure.servicebus import AutoLockRenewer, ServiceBusClient, ServiceBusReceiveMode
from config import (
    AsbOnlineCouponingConfig,  # noqa: TC002 — dlt evaluates annotations at runtime
)
from dlt.common.pipeline import (
    LoadInfo,  # noqa: TC002 — dlt evaluates annotations at runtime
)
from dlt.sources import (
    DltResource,  # noqa: TC002 — dlt evaluates annotations at runtime
)
from utils import _to_str

from prefect import get_run_logger, task
from prefect.blocks.system import Secret

if TYPE_CHECKING:
    from azure.servicebus import ServiceBusReceiver


def _parse_message_body(message_body: str) -> object:
    """Parse a Service Bus message body into a JSON-compatible Python value.

    Some upstream producers publish a JSON document as a JSON string literal.
    In that case, deserialize the nested JSON as well so dlt receives a
    structured object instead of a plain string.

    Args:
        message_body: Raw message body returned by the Azure Service Bus SDK.

    Returns:
        The decoded JSON payload.

    """
    payload = json.loads(message_body)

    if not isinstance(payload, str):
        return payload

    try:
        return json.loads(payload)
    except json.JSONDecodeError:
        return payload


def drain_messages(
    receiver: ServiceBusReceiver,
    renewer: AutoLockRenewer,
    config: AsbOnlineCouponingConfig,
) -> tuple[list[dict], list]:
    """Drain all available messages from the Service Bus subscription.

    Receives messages in batches until the subscription is empty or max_messages
    is reached. Each message's JSON body is parsed and enriched with Service Bus
    metadata. Messages with invalid JSON bodies are dead-lettered and skipped.

    Args:
        receiver: Open ServiceBusReceiver in PEEK_LOCK mode.
        renewer: Active AutoLockRenewer to keep message locks alive.
        config: Connector configuration containing receive settings.

    Returns:
        A tuple of (enriched_records, raw_messages) where enriched_records are
        dicts ready for dlt loading and raw_messages are the original
        ServiceBusReceivedMessage objects needed for completion.

    """
    logger = get_run_logger()
    enriched_records: list[dict] = []
    raw_messages: list = []
    service_bus_config = config.service_bus_config

    # Progress logging variables
    start_time = time.monotonic()
    poll_num: int = 0
    batch_num: int = 0
    invalid_json_count: int = 0
    dead_lettered_count: int = 0

    while True:
        poll_num += 1
        logger.info(
            "Polling subscription — attempt %d (cumulative accepted: %d).",
            poll_num,
            len(enriched_records),
        )

        batch = receiver.receive_messages(
            max_message_count=service_bus_config.max_message_count,
            max_wait_time=service_bus_config.max_wait_time,
        )

        if not batch:
            logger.info(
                "Subscription drained after %d poll(s) in %.1fs — no more messages"
                " available.",
                poll_num,
                time.monotonic() - start_time,
            )
            break

        batch_num += 1
        accepted_before_batch = len(enriched_records)
        hit_max_messages = False

        for msg in batch:
            renewer.register(
                receiver,
                msg,
                max_lock_renewal_duration=service_bus_config.max_lock_renewal_duration,
            )

            try:
                body = _parse_message_body(str(msg))
            except json.JSONDecodeError:
                invalid_json_count += 1
                if config.complete_messages_after_load:
                    logger.warning(
                        "Dead-lettering message %s: body is not valid JSON.",
                        msg.message_id,
                    )
                    receiver.dead_letter_message(
                        msg,
                        reason="InvalidJSON",
                        error_description="Message body is not valid JSON",
                    )
                    dead_lettered_count += 1
                else:
                    logger.warning(
                        "Skipping dead-letter for message %s in non-PROD environment"
                        " — message remains on subscription.",
                        msg.message_id,
                    )
                continue

            record = {
                "_message_id": str(msg.message_id) if msg.message_id else None,
                "_enqueued_time_utc": msg.enqueued_time_utc,
                "_sequence_number": msg.sequence_number,
                "_delivery_count": msg.delivery_count,
                "_enqueued_sequence_number": msg.enqueued_sequence_number,
                "_application_properties": (
                    {
                        str(_to_str(k)): _to_str(v)
                        for k, v in msg.application_properties.items()
                    }
                    if msg.application_properties
                    else {}
                ),
                "payload": body,
            }

            enriched_records.append(record)
            raw_messages.append(msg)

            if (
                config.max_messages is not None
                and len(enriched_records) >= config.max_messages
            ):
                logger.info(
                    "Reached max_messages limit (%d) in batch %d — cumulative"
                    " accepted: %d. Stopping receive loop.",
                    config.max_messages,
                    batch_num,
                    len(enriched_records),
                )
                hit_max_messages = True
                break

        logger.info(
            "Batch %d: received %d, accepted %d, cumulative accepted %d (%.1fs"
            " elapsed).",
            batch_num,
            len(batch),
            len(enriched_records) - accepted_before_batch,
            len(enriched_records),
            time.monotonic() - start_time,
        )

        if not hit_max_messages:
            continue

        # If max_messages was reached, stop receiving further batches.
        break

    logger.info(
        "Drained %d message(s) in %d batch(es) in %.1fs — %d invalid JSON"
        " (dead-lettered: %d, retained: %d).",
        len(enriched_records),
        batch_num,
        time.monotonic() - start_time,
        invalid_json_count,
        dead_lettered_count,
        invalid_json_count - dead_lettered_count,
    )
    return enriched_records, raw_messages


def complete_messages(
    receiver: ServiceBusReceiver,
    messages: list,
) -> tuple[int, int]:
    """Complete all received messages after a successful pipeline load.

    Marks each message as successfully processed, removing it permanently from
    the subscription. Logs but does not raise on individual completion failures
    to ensure partial completion is possible.

    Args:
        receiver: Open ServiceBusReceiver used to receive the messages.
        messages: List of ServiceBusReceivedMessage objects to complete.

    Returns:
        A tuple of (completed_count, failed_count).

    """
    logger = get_run_logger()
    completed = 0
    failed = 0

    for msg in messages:
        try:
            receiver.complete_message(msg)
            completed += 1
        except Exception:
            logger.exception(
                "Failed to complete message %s — reprocessed after lock expiry.",
                getattr(msg, "message_id", "unknown"),
            )
            failed += 1

    logger.info(
        "Message completion: %d completed, %d failed.",
        completed,
        failed,
    )
    return completed, failed


@dlt.source(max_table_nesting=0)
def asb_online_couponing_source(
    records: list[dict],
    config: AsbOnlineCouponingConfig,
) -> DltResource:
    """Create a dlt source from in-memory Service Bus message records.

    Wraps a list of already-received and enriched message records as a dlt
    resource. The resource uses merge write disposition with the Service Bus
    message ID as the merge key to ensure idempotent loads on retries.

    Args:
        records: List of enriched message dicts ready for loading.
        config: Connector configuration containing table name and schema settings.

    Returns:
        A dlt resource configured for merge loading.

    """
    # NOTE: Add primary_key once business keys are defined per topic for richer
    # deduplication. Currently uses _message_id (Service Bus message ID) as merge key.
    return dlt.resource(
        records,
        name=config.table_name,
        write_disposition={"disposition": "merge", "strategy": "upsert"},
        merge_key="_message_id",
        columns={"payload": {"data_type": "json"}},
    )


@task(
    name="Receive and Load Messages from Service Bus",
    retries=2,
    retry_delay_seconds=60,
)
def receive_and_load_messages(
    pipeline: dlt.Pipeline,
    config: AsbOnlineCouponingConfig,
) -> LoadInfo | None:
    """Receive messages from Service Bus and load them to Snowflake.

    Drains all available messages from the Azure Service Bus subscription,
    loads them into Snowflake via dlt, then completes the messages to remove
    them from the subscription. Uses PEEK_LOCK mode and AutoLockRenewer to
    prevent message lock expiry during long-running pipeline loads.

    Messages are only completed AFTER a successful pipeline run. On failure,
    messages remain locked until expiry and are automatically returned to the
    subscription for reprocessing.

    Args:
        pipeline: Configured dlt pipeline pointing to the target Snowflake dataset.
        config: Connector configuration with Service Bus and Snowflake settings.

    Returns:
        LoadInfo with metrics about the Snowflake load, or None if no messages
        were available in the subscription.

    """
    logger = get_run_logger()
    sbc = config.service_bus_config

    conn_str = Secret.load(sbc.connection_string_block_name).get()

    client = ServiceBusClient.from_connection_string(conn_str)
    receiver = client.get_subscription_receiver(
        topic_name=sbc.topic_name,
        subscription_name=sbc.subscription_name,
        receive_mode=ServiceBusReceiveMode.PEEK_LOCK,
        max_wait_time=sbc.max_wait_time,
        prefetch_count=sbc.prefetch_count,
    )
    renewer = AutoLockRenewer()
    enriched_records: list[dict] = []
    raw_messages: list = []

    try:
        enriched_records, raw_messages = drain_messages(receiver, renewer, config)

        if not enriched_records:
            logger.info("No messages found in subscription — nothing to load.")
            return None

        logger.info(
            "Received %d messages — starting Snowflake load.",
            len(enriched_records),
        )

        source = asb_online_couponing_source(enriched_records, config)

        pipeline_args = {
            "data": source,
            "schema_contract": config.snowflake_config.schema_contract,
            "loader_file_format": config.loader_file_format,
            "write_disposition": config.snowflake_config.write_disposition,
        }

        if config.refresh_mode:
            pipeline_args["refresh"] = config.refresh_mode

        load_info = pipeline.run(**pipeline_args)

        if config.complete_messages_after_load:
            completed, failed = complete_messages(receiver, raw_messages)
            logger.info(
                "Pipeline load complete. Completed %d messages, %d failed to complete.",
                completed,
                failed,
            )
        else:
            logger.info(
                "Skipping message completion"
                " (complete_messages_after_load=False, env=%s)."
                " %d messages remain on subscription.",
                config.env,
                len(raw_messages),
            )

    except Exception:
        logger.exception(
            "Pipeline run failed — %d messages will return to subscription.",
            len(raw_messages),
        )
        raise

    else:
        return load_info

    finally:
        renewer.close()
        receiver.close()
        client.close()
