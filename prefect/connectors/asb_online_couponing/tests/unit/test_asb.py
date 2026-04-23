"""Unit tests for asb module: receive_message_batch, complete, load_messages."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from asb import (
    BatchResult,
    CompletionResult,
    asb_online_couponing_source,
    complete_messages,
    receive_and_load_messages,
    receive_message_batch,
)

from prefect.logging import disable_run_logger


def make_mock_message(  # noqa: PLR0913
    message_id: str = "test-message-id",
    body: str = '{"key": "value"}',
    enqueued_time_utc: datetime | None = None,
    sequence_number: int = 1,
    delivery_count: int = 1,
    application_properties: dict | None = None,
) -> MagicMock:
    """Create a mock ServiceBusReceivedMessage for testing."""
    msg = MagicMock()
    msg.message_id = message_id
    msg.__str__ = MagicMock(return_value=body)
    msg.enqueued_time_utc = enqueued_time_utc or datetime(
        2026,
        1,
        1,
        12,
        0,
        0,
        tzinfo=UTC,
    )
    msg.sequence_number = sequence_number
    msg.delivery_count = delivery_count
    msg.application_properties = application_properties or {}
    return msg


@pytest.mark.unit
class TestReceiveMessageBatch:
    """Tests for the receive_message_batch helper function."""

    def test_empty_batch_returns_empty_lists(self, connector_config):
        """When subscription returns empty, returns empty records and messages."""
        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(
                receiver,
                renewer,
                connector_config,
            )

        assert result.enriched_records == []
        assert result.raw_messages == []

    def test_parses_json_body_into_payload_field(self, connector_config):
        """Valid JSON body is nested under payload, not flattened to top level."""
        msg = make_mock_message(
            message_id="msg-001",
            body='{"promotionId": "promo-123", "name": "Summer Sale"}',
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(
                receiver,
                renewer,
                connector_config,
            )

        assert len(result.enriched_records) == 1
        assert result.enriched_records[0]["payload"] == {
            "promotionId": "promo-123",
            "name": "Summer Sale",
        }
        assert "promotionId" not in result.enriched_records[0]
        assert "name" not in result.enriched_records[0]

    def test_enriches_records_with_metadata_and_payload(self, connector_config):
        """Metadata fields stay top-level and original JSON stays under payload."""
        enqueued_time = datetime(2026, 3, 17, 10, 0, 0, tzinfo=UTC)
        msg = make_mock_message(
            message_id="msg-meta-001",
            body='{"key": "value"}',
            enqueued_time_utc=enqueued_time,
            sequence_number=42,
            delivery_count=1,
        )
        msg.enqueued_sequence_number = 777
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(receiver, renewer, connector_config)

        assert result.enriched_records[0]["_message_id"] == "msg-meta-001"
        assert result.enriched_records[0]["_enqueued_time_utc"] == enqueued_time
        assert result.enriched_records[0]["_sequence_number"] == 42
        assert result.enriched_records[0]["_delivery_count"] == 1
        assert result.enriched_records[0]["_enqueued_sequence_number"] == 777
        assert result.enriched_records[0]["_application_properties"] == {}
        assert result.enriched_records[0]["payload"] == {"key": "value"}

    def test_parses_double_encoded_json_body_into_payload_field(
        self,
        connector_config,
    ):
        """Double-encoded JSON payloads are decoded into structured objects."""
        payload = {
            "promotionId": "promo-123",
            "name": "Summer Sale",
        }
        msg = make_mock_message(
            message_id="msg-double-encoded",
            body=json.dumps(json.dumps(payload)),
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(
                receiver,
                renewer,
                connector_config,
            )

        assert len(result.enriched_records) == 1
        assert len(result.raw_messages) == 1
        assert result.enriched_records[0]["payload"] == payload

    def test_captures_application_properties(self, connector_config):
        """Application properties dict is captured as _application_properties."""
        msg = make_mock_message(
            message_id="msg-app-001",
            body='{"event": "coupon_created"}',
            application_properties={"source": "incentives", "version": "2"},
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(receiver, renewer, connector_config)

        assert result.enriched_records[0]["_application_properties"] == {
            "source": "incentives",
            "version": "2",
        }

    def test_dead_letters_invalid_json(self, connector_config):
        """Messages with invalid JSON body are dead-lettered and skipped."""
        connector_config.complete_messages_after_load = True
        msg = make_mock_message(
            message_id="msg-bad-json",
            body="this is not json {{{",
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(
                receiver,
                renewer,
                connector_config,
            )

        assert result.enriched_records == []
        assert result.raw_messages == []
        receiver.dead_letter_message.assert_called_once_with(
            msg,
            reason="InvalidJSON",
            error_description="Message body is not valid JSON",
        )

    def test_does_not_poll_subscription_more_than_once(self, connector_config):
        """Issues exactly one receive_messages call regardless of batch size."""
        batch = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(5)]
        receiver = MagicMock()
        receiver.receive_messages.return_value = batch
        renewer = MagicMock()

        with disable_run_logger():
            receive_message_batch(receiver, renewer, connector_config)

        assert receiver.receive_messages.call_count == 1

    def test_passes_remaining_budget_as_max_count_when_smaller(self, connector_config):
        """Uses remaining_budget instead of max_message_count when budget is tighter."""
        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with disable_run_logger():
            receive_message_batch(
                receiver,
                renewer,
                connector_config,
                remaining_budget=3,
            )

        call_kwargs = receiver.receive_messages.call_args.kwargs
        assert call_kwargs["max_message_count"] == 3

    def test_uses_max_message_count_when_budget_is_larger(self, connector_config):
        """Uses max_message_count when remaining_budget is larger than the batch cap."""
        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()
        connector_config.service_bus_config.max_message_count = 5

        with disable_run_logger():
            receive_message_batch(
                receiver,
                renewer,
                connector_config,
                remaining_budget=100,
            )

        call_kwargs = receiver.receive_messages.call_args.kwargs
        assert call_kwargs["max_message_count"] == 5

    def test_uses_max_message_count_when_budget_is_none(self, connector_config):
        """Uses max_message_count unchanged when no remaining_budget is provided."""
        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()
        connector_config.service_bus_config.max_message_count = 10

        with disable_run_logger():
            receive_message_batch(
                receiver,
                renewer,
                connector_config,
                remaining_budget=None,
            )

        call_kwargs = receiver.receive_messages.call_args.kwargs
        assert call_kwargs["max_message_count"] == 10

    def test_registers_each_message_with_renewer(self, connector_config):
        """Each received message is registered with the AutoLockRenewer."""
        msgs = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        receiver = MagicMock()
        receiver.receive_messages.return_value = msgs
        renewer = MagicMock()

        with disable_run_logger():
            receive_message_batch(receiver, renewer, connector_config)

        assert renewer.register.call_count == 3

    def test_dead_letter_skipped_when_flag_disabled(self, connector_config, caplog):
        """In non-PROD, invalid JSON messages are NOT dead-lettered; warning logged."""
        import logging

        connector_config.complete_messages_after_load = False
        msg = make_mock_message(
            message_id="msg-bad-json-no-dl",
            body="this is not json {{{",
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with (
            caplog.at_level(logging.WARNING),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            result = receive_message_batch(
                receiver,
                renewer,
                connector_config,
            )

        assert result.enriched_records == []
        assert result.raw_messages == []
        receiver.dead_letter_message.assert_not_called()
        assert any("msg-bad-json-no-dl" in m for m in caplog.messages)

    def test_dead_letter_called_when_flag_enabled(self, connector_config):
        """In PROD, invalid JSON messages are dead-lettered."""
        connector_config.complete_messages_after_load = True
        msg = make_mock_message(
            message_id="msg-bad-json-dl",
            body="this is not json {{{",
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(
                receiver,
                renewer,
                connector_config,
            )

        assert result.enriched_records == []
        assert result.raw_messages == []
        receiver.dead_letter_message.assert_called_once_with(
            msg,
            reason="InvalidJSON",
            error_description="Message body is not valid JSON",
        )

    def test_logs_polling_message_before_receive(self, connector_config, caplog):
        """Logs a message indicating it is polling before calling receive_messages."""
        import logging

        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            receive_message_batch(receiver, renewer, connector_config)

        assert any("Polling subscription" in message for message in caplog.messages)

    def test_logs_empty_batch_when_subscription_returns_nothing(
        self,
        connector_config,
        caplog,
    ):
        """Logs an informational message when the receive call returns nothing."""
        import logging

        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            receive_message_batch(receiver, renewer, connector_config)

        assert any("empty batch" in message for message in caplog.messages)

    def test_logs_batch_receive_summary(self, connector_config, caplog):
        """Logs received/accepted/invalid counts after processing a batch."""
        import logging

        batch = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        receiver = MagicMock()
        receiver.receive_messages.return_value = batch
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            receive_message_batch(receiver, renewer, connector_config)

        assert any(
            "3 messages received" in message and "3 accepted" in message
            for message in caplog.messages
        )

    def test_logs_dead_letter_and_retained_counts_in_summary(
        self,
        connector_config,
        caplog,
    ):
        """Summary log includes invalid JSON outcomes (dead-lettered and retained)."""
        import logging

        connector_config.complete_messages_after_load = True
        invalid = make_mock_message(
            message_id="msg-invalid-dl",
            body="this is not json {{{",
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [invalid]
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            receive_message_batch(receiver, renewer, connector_config)

        assert any(
            "1 invalid JSON" in message
            and "dead-lettered: 1" in message
            and "retained: 0" in message
            for message in caplog.messages
        )


@pytest.mark.unit
class TestAsbOnlineCouponingSource:
    """Tests for dlt source definition contract."""

    def test_source_declares_payload_as_json_column(self, connector_config):
        """dlt.resource is called with json hint for payload column."""
        records = [{"payload": {"couponId": "c-1"}, "_message_id": "m1"}]

        with patch("asb.dlt.resource") as mock_resource:
            asb_online_couponing_source(records, connector_config)

        mock_resource.assert_called_once()
        _, kwargs = mock_resource.call_args
        assert kwargs["columns"] == {"payload": {"data_type": "json"}}


@pytest.mark.unit
class TestCompleteMessages:
    """Tests for the complete_messages helper function."""

    def test_completes_all_messages(self):
        """Calls complete_message for every message in the list."""
        receiver = MagicMock()
        messages = [MagicMock() for _ in range(3)]

        with disable_run_logger():
            cr = complete_messages(receiver, messages)

        assert cr.completed == 3
        assert cr.failed == 0
        assert receiver.complete_message.call_count == 3

    def test_returns_zero_counts_for_empty_list(self):
        """Returns (0, 0) when messages list is empty."""
        receiver = MagicMock()

        with disable_run_logger():
            cr = complete_messages(receiver, [])

        assert cr.completed == 0
        assert cr.failed == 0

    def test_handles_completion_failure_gracefully(self):
        """Logs failed completions and returns failed count without raising."""
        receiver = MagicMock()
        receiver.complete_message.side_effect = Exception("Lock expired")
        messages = [MagicMock(), MagicMock()]

        with disable_run_logger():
            cr = complete_messages(receiver, messages)

        assert cr.completed == 0
        assert cr.failed == 2
        # Should not have raised

    def test_partial_completion_failure(self):
        """Counts partial successes and failures correctly."""
        receiver = MagicMock()
        # First message succeeds, second fails
        receiver.complete_message.side_effect = [None, Exception("Lock expired")]
        messages = [MagicMock(), MagicMock()]

        with disable_run_logger():
            cr = complete_messages(receiver, messages)

        assert cr.completed == 1
        assert cr.failed == 1


@pytest.mark.unit
class TestReceiveMessageBatchMetadataEdgeCases:
    """Tests for metadata enrichment edge cases in receive_message_batch."""

    def test_enriches_enqueued_sequence_number(self, connector_config):
        """Record includes _enqueued_sequence_number from the Service Bus message."""
        msg = make_mock_message(
            message_id="msg-seq",
            body='{"key": "value"}',
        )
        msg.enqueued_sequence_number = 9999
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(receiver, renewer, connector_config)

        assert result.enriched_records[0]["_enqueued_sequence_number"] == 9999

    def test_converts_bytes_application_properties_to_strings(self, connector_config):
        """Bytes keys and values in application_properties are decoded to strings."""
        msg = make_mock_message(
            message_id="msg-bytes",
            body='{"key": "value"}',
            application_properties={
                "string_key": "already_a_string",
                "bytes_key": b"bytes_value",
                b"bytes_name": "str_value",
                b"bytes_name_bytes_val": b"bytes_value2",
            },
        )
        receiver = MagicMock()
        receiver.receive_messages.return_value = [msg]
        renewer = MagicMock()

        with disable_run_logger():
            result = receive_message_batch(receiver, renewer, connector_config)

        props = result.enriched_records[0]["_application_properties"]
        assert props["string_key"] == "already_a_string"
        assert props["bytes_key"] == "bytes_value"
        assert isinstance(props["bytes_key"], str)
        assert props["bytes_name"] == "str_value"
        assert props["bytes_name_bytes_val"] == "bytes_value2"
        assert all(isinstance(k, str) for k in props)

    def test_remaining_budget_caps_max_count_in_receive_call(self, connector_config):
        """remaining_budget limits the max_count forwarded to receive_messages."""
        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()
        connector_config.service_bus_config.max_message_count = 100

        with disable_run_logger():
            receive_message_batch(
                receiver,
                renewer,
                connector_config,
                remaining_budget=5,
            )

        call_kwargs = receiver.receive_messages.call_args.kwargs
        assert call_kwargs["max_message_count"] == 5


@pytest.mark.unit
class TestReceiveAndLoadMessages:
    """Tests for the receive_and_load_messages Prefect task."""

    def _make_batch_sequence(self, *batches: tuple) -> list:
        """Build side_effect for receive_message_batch ending with empty.

        Each batch should be a (records, raw_messages) 2-tuple.
        Returns a list of BatchResult objects ending with an empty one.
        """
        return [
            BatchResult(
                enriched_records=recs,
                raw_messages=raw,
                received_count=len(recs),
            )
            for recs, raw in batches
        ] + [BatchResult()]

    def test_returns_none_when_subscription_empty(self, connector_config):
        """Returns None without calling pipeline.run when first batch is empty."""
        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                return_value=BatchResult(),
            ),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()

            result = receive_and_load_messages.fn(pipeline, connector_config)

        assert result is None
        pipeline.run.assert_not_called()

    def test_runs_pipeline_when_messages_available(self, connector_config):
        """pipeline.run is called with the dlt source when a batch has messages."""
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        pipeline.run.assert_called_once()
        assert pipeline.run.call_args.kwargs["loader_file_format"] == "jsonl"
        assert result == load_info

    def test_pipeline_run_receives_refresh_mode_when_configured(self, connector_config):
        """pipeline.run receives refresh when refresh_mode is configured."""
        connector_config.refresh_mode = "drop_resources"
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        assert result == load_info
        assert pipeline.run.call_args.kwargs["refresh"] == "drop_resources"

    def test_pipeline_run_omits_refresh_when_refresh_mode_is_none(
        self,
        connector_config,
    ):
        """pipeline.run does not receive refresh when refresh_mode is not set."""
        connector_config.refresh_mode = None
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        assert result == load_info
        assert "refresh" not in pipeline.run.call_args.kwargs

    def test_messages_completed_only_after_successful_load(self, connector_config):
        """complete_messages is called only after a successful pipeline.run."""
        connector_config.complete_messages_after_load = True
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        mock_complete = MagicMock(return_value=CompletionResult(completed=1))

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()

            receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_called_once()

    def test_messages_not_completed_on_pipeline_failure(self, connector_config):
        """Messages are NOT completed when pipeline.run raises; exception propagates."""
        connector_config.complete_messages_after_load = True
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        mock_complete = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.side_effect = RuntimeError("Load failed")

            with pytest.raises(RuntimeError, match="Load failed"):
                receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_not_called()

    def test_messages_not_completed_when_flag_disabled(self, connector_config, caplog):
        """complete_messages is NOT called per batch when flag is False."""
        import logging

        connector_config.complete_messages_after_load = False
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()
        mock_complete = MagicMock(return_value=CompletionResult(completed=1))

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_not_called()
        assert result == load_info
        assert any("Skipping completion" in m for m in caplog.messages)
        assert any("DEV" in m for m in caplog.messages)

    def test_messages_completed_when_flag_enabled(self, connector_config):
        """complete_messages IS called when complete_messages_after_load is True."""
        connector_config.complete_messages_after_load = True
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()
        mock_complete = MagicMock(return_value=CompletionResult(completed=1))

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence((records, raw)),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_called_once()
        assert result == load_info

    def test_invalid_only_batch_does_not_stop_polling(self, connector_config):
        """When a batch has only invalid JSON, polling continues for valid messages."""
        connector_config.complete_messages_after_load = True
        valid_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        valid_raw = [MagicMock()]
        load_info = MagicMock()

        # Batch 1: all invalid (received_count=1, enriched=[])
        # Batch 2: valid messages
        # Batch 3: empty — stops loop
        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=[
                    BatchResult(received_count=1),
                    BatchResult(
                        enriched_records=valid_records,
                        raw_messages=valid_raw,
                        received_count=1,
                    ),
                    BatchResult(),
                ],
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        pipeline.run.assert_called_once()
        assert result is load_info

    def test_pipeline_run_called_once_per_non_empty_batch(self, connector_config):
        """pipeline.run is invoked once for each batch, not once for all messages."""
        connector_config.complete_messages_after_load = True
        batch1_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        batch2_records = [{"payload": {"idx": 1}, "_message_id": "m2"}]
        batch1_raw = [MagicMock()]
        batch2_raw = [MagicMock()]
        load_info = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence(
                    (batch1_records, batch1_raw),
                    (batch2_records, batch2_raw),
                ),
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            receive_and_load_messages.fn(pipeline, connector_config)

        assert pipeline.run.call_count == 2

    def test_complete_messages_called_once_per_batch(self, connector_config):
        """complete_messages is invoked once per batch that was successfully loaded."""
        connector_config.complete_messages_after_load = True
        batch1_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        batch2_records = [{"payload": {"idx": 1}, "_message_id": "m2"}]
        batch1_raw = [MagicMock()]
        batch2_raw = [MagicMock()]
        mock_complete = MagicMock(return_value=CompletionResult(completed=1))
        load_info = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence(
                    (batch1_records, batch1_raw),
                    (batch2_records, batch2_raw),
                ),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            receive_and_load_messages.fn(pipeline, connector_config)

        assert mock_complete.call_count == 2

    def test_returns_last_load_info_from_multiple_batches(self, connector_config):
        """Returns the LoadInfo from the final batch, not the first."""
        connector_config.complete_messages_after_load = True
        batch1_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        batch2_records = [{"payload": {"idx": 1}, "_message_id": "m2"}]
        batch1_raw = [MagicMock()]
        batch2_raw = [MagicMock()]
        load_info_1 = MagicMock(name="load_info_1")
        load_info_2 = MagicMock(name="load_info_2")

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence(
                    (batch1_records, batch1_raw),
                    (batch2_records, batch2_raw),
                ),
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.side_effect = [load_info_1, load_info_2]

            result = receive_and_load_messages.fn(pipeline, connector_config)

        assert result is load_info_2

    def test_later_batch_failure_does_not_affect_prior_completed_batches(
        self,
        connector_config,
    ):
        """Earlier completed batches are unaffected when a later batch load fails."""
        connector_config.complete_messages_after_load = True
        batch1_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        batch2_records = [{"payload": {"idx": 1}, "_message_id": "m2"}]
        batch1_raw = [MagicMock()]
        batch2_raw = [MagicMock()]
        mock_complete = MagicMock(return_value=CompletionResult(completed=1))

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence(
                    (batch1_records, batch1_raw),
                    (batch2_records, batch2_raw),
                ),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            # First batch succeeds, second batch load fails
            pipeline.run.side_effect = [MagicMock(), RuntimeError("Load failed")]

            with pytest.raises(RuntimeError, match="Load failed"):
                receive_and_load_messages.fn(pipeline, connector_config)

        # Batch 1 was completed, batch 2 was not
        assert mock_complete.call_count == 1
        from unittest.mock import ANY

        mock_complete.assert_called_once_with(ANY, batch1_raw)

    def test_skips_completion_for_each_batch_when_flag_disabled(
        self,
        connector_config,
    ):
        """complete_messages never called across multiple batches when flag is off."""
        connector_config.complete_messages_after_load = False
        batch1_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        batch2_records = [{"payload": {"idx": 1}, "_message_id": "m2"}]
        batch1_raw = [MagicMock()]
        batch2_raw = [MagicMock()]
        mock_complete = MagicMock(return_value=CompletionResult(completed=1))

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence(
                    (batch1_records, batch1_raw),
                    (batch2_records, batch2_raw),
                ),
            ),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = MagicMock()

            receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_not_called()

    def test_logs_cumulative_summary_at_end(self, connector_config, caplog):
        """A final summary log is emitted after all batches complete."""
        import logging

        connector_config.complete_messages_after_load = True
        batch1_records = [{"payload": {"idx": 0}, "_message_id": "m1"}]
        batch2_records = [{"payload": {"idx": 1}, "_message_id": "m2"}]
        batch1_raw = [MagicMock()]
        batch2_raw = [MagicMock()]

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch(
                "asb.receive_message_batch",
                side_effect=self._make_batch_sequence(
                    (batch1_records, batch1_raw),
                    (batch2_records, batch2_raw),
                ),
            ),
            patch("asb.complete_messages", return_value=CompletionResult(completed=1)),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = MagicMock()

            receive_and_load_messages.fn(pipeline, connector_config)

        assert any("Processing complete" in m for m in caplog.messages)
        assert any("2 batch(es)" in m for m in caplog.messages)
        assert any("2 record(s) loaded" in m for m in caplog.messages)
