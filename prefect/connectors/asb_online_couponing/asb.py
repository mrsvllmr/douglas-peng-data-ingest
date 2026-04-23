"""Azure Service Bus receive, complete, and load helpers.

This module contains all Azure Service Bus plumbing: receiving one batch of
messages from a subscription, completing messages after a successful Snowflake
load, the dlt source definition, and the Prefect task that orchestrates the
repeated receive/load/complete cycle. Keeping this logic separate from the
flow entry point (main.py) makes every piece independently testable without a
live Prefect flow context.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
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
    import logging

    from azure.servicebus import ServiceBusReceiver


@dataclass
class BatchResult:
    """Result of a single receive_message_batch call."""

    enriched_records: list[dict] = field(default_factory=list)
    raw_messages: list = field(default_factory=list)
    received_count: int = 0
    invalid_json_count: int = 0
    dead_lettered_count: int = 0

    @property
    def is_empty(self) -> bool:
        """True when Service Bus returned no messages at all."""
        return self.received_count == 0

    @property
    def has_valid_records(self) -> bool:
        """True when at least one message passed JSON validation."""
        return bool(self.enriched_records)

    @property
    def accepted_count(self) -> int:
        """Number of messages that passed validation."""
        return len(self.enriched_records)

    @property
    def retained_count(self) -> int:
        """Invalid messages kept on subscription (not dead-lettered)."""
        return self.invalid_json_count - self.dead_lettered_count

    def log_summary(self, logger: logging.Logger) -> None:
        """Log a one-line summary of the batch receive outcome."""
        logger.info(
            "Batch loaded: %d messages received (%d accepted,"
            " %d invalid JSON [dead-lettered: %d, retained: %d]).",
            self.received_count,
            self.accepted_count,
            self.invalid_json_count,
            self.dead_lettered_count,
            self.retained_count,
        )


@dataclass
class CompletionResult:
    """Result of completing a batch of messages."""

    completed: int = 0
    failed: int = 0

    def log_summary(self, logger: logging.Logger) -> None:
        """Log a one-line summary of the completion outcome."""
        logger.info(
            "Message completion: %d completed, %d failed.",
            self.completed,
            self.failed,
        )


@dataclass
class ProcessingStats:
    """Cumulative metrics across all batches in a single task run."""

    processed_batches: int = 0
    total_loaded: int = 0
    total_completed: int = 0
    total_failed_completions: int = 0

    def record_batch(
        self,
        batch: BatchResult,
        completion: CompletionResult | None = None,
    ) -> None:
        """Update cumulative counters after one batch cycle."""
        self.processed_batches += 1
        self.total_loaded += batch.accepted_count
        if completion is not None:
            self.total_completed += completion.completed
            self.total_failed_completions += completion.failed

    def log_summary(
        self,
        logger: logging.Logger,
        elapsed: float,
    ) -> None:
        """Log the final processing summary."""
        logger.info(
            "Processing complete: %d batch(es), %d record(s)"
            " loaded, %d completed, %d failed completions,"
            " %.1fs total.",
            self.processed_batches,
            self.total_loaded,
            self.total_completed,
            self.total_failed_completions,
            elapsed,
        )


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


def receive_message_batch(
    receiver: ServiceBusReceiver,
    renewer: AutoLockRenewer,
    config: AsbOnlineCouponingConfig,
    remaining_budget: int | None = None,
) -> BatchResult:
    """Receive one batch of messages from the Service Bus subscription.

    Issues a single receive_messages() call and processes the returned
    messages. Each message's JSON body is parsed and enriched with Service Bus
    metadata. Messages with invalid JSON bodies are dead-lettered and skipped
    in PROD; in DEV/QA they are logged and skipped without dead-lettering.
    Caps the receive count at remaining_budget to honour max_messages across
    repeated calls.

    Args:
        receiver: Open ServiceBusReceiver in PEEK_LOCK mode.
        renewer: Active AutoLockRenewer to keep message locks alive.
        config: Connector configuration containing receive settings.
        remaining_budget: Maximum number of messages to accept in this call.
            When None, accepts up to max_message_count messages. Pass the
            remaining max_messages allowance to prevent overshoot across
            multiple batches.

    Returns:
        A BatchResult containing enriched records ready for dlt loading,
        the original raw messages needed for completion, and receive/
        validation metrics. Use ``result.is_empty`` to check whether the
        subscription had no messages at all, and ``result.has_valid_records``
        to check whether any messages passed JSON validation.

    """
    logger = get_run_logger()
    sbc = config.service_bus_config

    max_count = (
        min(sbc.max_message_count, remaining_budget)
        if remaining_budget is not None
        else sbc.max_message_count
    )
    logger.info(
        "Polling subscription — waiting up to %ds for up to %d message(s).",
        sbc.max_wait_time,
        max_count,
    )

    batch = receiver.receive_messages(
        max_message_count=max_count,
        max_wait_time=sbc.max_wait_time,
    )

    if not batch:
        logger.info(
            "Subscription returned empty batch — no messages available.",
        )
        return BatchResult()

    result = BatchResult(received_count=len(batch))

    for msg in batch:
        renewer.register(
            receiver,
            msg,
            max_lock_renewal_duration=sbc.max_lock_renewal_duration,
        )

        try:
            body = _parse_message_body(str(msg))
        except json.JSONDecodeError:
            result.invalid_json_count += 1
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
                result.dead_lettered_count += 1
            else:
                logger.warning(
                    "Skipping dead-letter for message %s in non-PROD"
                    " environment — message remains on subscription.",
                    msg.message_id,
                )
            continue

        record = {
            "_message_id": (str(msg.message_id) if msg.message_id else None),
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

        result.enriched_records.append(record)
        result.raw_messages.append(msg)

    result.log_summary(logger)
    return result


def complete_messages(
    receiver: ServiceBusReceiver,
    messages: list,
) -> CompletionResult:
    """Complete all received messages after a successful pipeline load.

    Marks each message as successfully processed, removing it permanently from
    the subscription. Logs but does not raise on individual completion failures
    to ensure partial completion is possible.

    Args:
        receiver: Open ServiceBusReceiver used to receive the messages.
        messages: List of ServiceBusReceivedMessage objects to complete.

    Returns:
        A CompletionResult with completed and failed counts.

    """
    logger = get_run_logger()
    result = CompletionResult()

    for msg in messages:
        try:
            receiver.complete_message(msg)
            result.completed += 1
        except Exception:
            logger.exception(
                "Failed to complete message %s — reprocessed after lock expiry.",
                getattr(msg, "message_id", "unknown"),
            )
            result.failed += 1

    result.log_summary(logger)
    return result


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
def receive_and_load_messages(  # noqa: PLR0915, C901
    pipeline: dlt.Pipeline,
    config: AsbOnlineCouponingConfig,
) -> LoadInfo | None:
    """Receive messages from Service Bus and load them to Snowflake in batches.

    Processes the Azure Service Bus subscription one batch at a time: receives
    up to max_message_count messages, loads them to Snowflake via dlt, completes
    them, then polls again until the subscription is empty or max_messages is
    reached. Completing each batch immediately after its load means only the
    current in-flight batch is replayed if a later batch fails.

    Uses PEEK_LOCK mode with AutoLockRenewer to keep per-batch message locks
    alive during loading. Batch size is governed by
    service_bus_config.max_message_count.

    Args:
        pipeline: Configured dlt pipeline pointing to the target Snowflake dataset.
        config: Connector configuration with Service Bus and Snowflake settings.

    Returns:
        LoadInfo from the last successful batch load, or None if the subscription
        was empty on the first poll.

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

    task_start = time.monotonic()
    stats = ProcessingStats()
    remaining = config.max_messages
    last_load_info: LoadInfo | None = None
    batch = BatchResult()

    try:
        while True:
            batch = BatchResult()
            batch_start = time.monotonic()

            batch = receive_message_batch(
                receiver,
                renewer,
                config,
                remaining,
            )

            # received_count == 0: subscription is truly empty.
            if batch.is_empty:
                if stats.processed_batches == 0:
                    logger.info(
                        "No messages found in subscription — nothing to load.",
                    )
                    return None
                break

            # All messages were invalid JSON — keep polling for valid ones.
            if not batch.has_valid_records:
                logger.info(
                    "Batch contained only invalid messages; continuing to poll.",
                )
                continue

            # At least one valid message — load it to Snowflake.
            batch_num = stats.processed_batches + 1
            logger.info(
                "Batch %d: Loading %d message(s) into Snowflake…",
                batch_num,
                batch.accepted_count,
            )

            source = asb_online_couponing_source(
                batch.enriched_records,
                config,
            )

            pipeline_args = {
                "data": source,
                "schema_contract": config.snowflake_config.schema_contract,
                "loader_file_format": config.loader_file_format,
                "write_disposition": (config.snowflake_config.write_disposition),
            }

            if config.refresh_mode:
                pipeline_args["refresh"] = config.refresh_mode

            last_load_info = pipeline.run(**pipeline_args)
            batch_elapsed = time.monotonic() - batch_start

            # Complete messages only after successful load.
            completion: CompletionResult | None = None
            if config.complete_messages_after_load:
                completion = complete_messages(
                    receiver,
                    batch.raw_messages,
                )
                logger.info(
                    "Batch %d complete: %d loaded, %d completed, %d failed (%.1fs).",
                    batch_num,
                    batch.accepted_count,
                    completion.completed,
                    completion.failed,
                    batch_elapsed,
                )
            else:
                logger.info(
                    "Batch %d loaded: %d message(s)."
                    " Skipping completion"
                    " (complete_messages_after_load=False,"
                    " env=%s). %.1fs.",
                    batch_num,
                    batch.accepted_count,
                    config.env,
                    batch_elapsed,
                )

            stats.record_batch(batch, completion)

            if remaining is not None:
                remaining -= batch.accepted_count
                if remaining <= 0:
                    logger.info(
                        "Reached max_messages budget — stopping after batch %d.",
                        stats.processed_batches,
                    )
                    break

    except Exception:
        logger.exception(
            "Pipeline run failed — %d message(s) in current batch"
            " will return to subscription.",
            len(batch.raw_messages),
        )
        raise

    else:
        stats.log_summary(logger, time.monotonic() - task_start)
        return last_load_info

    finally:
        renewer.close()
        receiver.close()
        client.close()
