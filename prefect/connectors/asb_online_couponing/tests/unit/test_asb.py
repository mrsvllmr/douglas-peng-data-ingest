"""Unit tests for the asb module (drain, complete, and receive_and_load_messages)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import MagicMock, patch

import pytest
from asb import (
    asb_online_couponing_source,
    complete_messages,
    drain_messages,
    receive_and_load_messages,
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
class TestDrainMessages:
    """Tests for the drain_messages helper function."""

    def _make_receiver(self, message_batches: list[list]) -> MagicMock:
        """Create a mock receiver that returns batches sequentially, then empty."""
        receiver = MagicMock()
        receiver.receive_messages.side_effect = [*message_batches, []]
        return receiver

    def test_empty_subscription_returns_empty_lists(self, connector_config):
        """When subscription is empty, returns empty data and messages lists."""
        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert records == []
        assert messages == []

    def test_parses_json_body_into_payload_field(self, connector_config):
        """Valid JSON body is nested under payload, not flattened to top level."""
        msg = make_mock_message(
            message_id="msg-001",
            body='{"promotionId": "promo-123", "name": "Summer Sale"}',
        )
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert len(records) == 1
        assert records[0]["payload"] == {
            "promotionId": "promo-123",
            "name": "Summer Sale",
        }
        assert "promotionId" not in records[0]
        assert "name" not in records[0]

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
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, _ = drain_messages(receiver, renewer, connector_config)

        assert records[0]["_message_id"] == "msg-meta-001"
        assert records[0]["_enqueued_time_utc"] == enqueued_time
        assert records[0]["_sequence_number"] == 42
        assert records[0]["_delivery_count"] == 1
        assert records[0]["_enqueued_sequence_number"] == 777
        assert records[0]["_application_properties"] == {}
        assert records[0]["payload"] == {"key": "value"}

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
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert len(records) == 1
        assert len(messages) == 1
        assert records[0]["payload"] == payload

    def test_captures_application_properties(self, connector_config):
        """Application properties dict is captured as _application_properties."""
        msg = make_mock_message(
            message_id="msg-app-001",
            body='{"event": "coupon_created"}',
            application_properties={"source": "incentives", "version": "2"},
        )
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, _ = drain_messages(receiver, renewer, connector_config)

        assert records[0]["_application_properties"] == {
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
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert records == []
        assert messages == []
        receiver.dead_letter_message.assert_called_once_with(
            msg,
            reason="InvalidJSON",
            error_description="Message body is not valid JSON",
        )

    def test_loops_until_subscription_empty(self, connector_config):
        """Continues receiving until subscription is drained (empty batch returned)."""
        batch1 = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        batch2 = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3, 6)]
        receiver = self._make_receiver([batch1, batch2])
        renewer = MagicMock()
        connector_config.max_messages = None  # no limit

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert len(records) == 6
        assert receiver.receive_messages.call_count == 3  # 2 batches + 1 empty

    def test_logs_polling_heartbeat_before_receive(self, connector_config, caplog):
        """Logs a polling heartbeat before the first receive_messages call."""
        import logging

        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any("Polling subscription" in message for message in caplog.messages)
        assert any("attempt 1" in message for message in caplog.messages)

    def test_logs_empty_drain_includes_poll_count(self, connector_config, caplog):
        """Empty drain log includes the number of receive poll attempts."""
        import logging

        receiver = MagicMock()
        receiver.receive_messages.return_value = []
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any("after 1 poll(s)" in message for message in caplog.messages)

    def test_logs_poll_count_increments_across_batches(
        self,
        connector_config,
        caplog,
    ):
        """Polling attempt count increments per receive and drain log reflects total."""
        import logging

        batch1 = [make_mock_message("msg-1", '{"idx": 1}')]
        batch2 = [make_mock_message("msg-2", '{"idx": 2}')]
        receiver = self._make_receiver([batch1, batch2])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any("attempt 1" in message for message in caplog.messages)
        assert any("attempt 2" in message for message in caplog.messages)
        assert any("attempt 3" in message for message in caplog.messages)
        assert any("after 3 poll(s)" in message for message in caplog.messages)

    def test_logs_per_batch_metrics_for_valid_messages(
        self,
        connector_config,
        caplog,
    ):
        """Logs received/accepted/cumulative metrics after processing a batch."""
        import logging

        batch = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        receiver = self._make_receiver([batch])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any(
            "Batch 1:" in message
            and "received 3" in message
            and "accepted 3" in message
            and "cumulative accepted 3" in message
            for message in caplog.messages
        )

    def test_logs_per_batch_metrics_across_multiple_batches(
        self,
        connector_config,
        caplog,
    ):
        """Logs per-batch metrics with cumulative accepted counts across polls."""
        import logging

        batch1 = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        batch2 = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3, 6)]
        receiver = self._make_receiver([batch1, batch2])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any(
            "Batch 1:" in message
            and "received 3" in message
            and "cumulative accepted 3" in message
            for message in caplog.messages
        )
        assert any(
            "Batch 2:" in message
            and "received 3" in message
            and "cumulative accepted 6" in message
            for message in caplog.messages
        )

    def test_logs_max_messages_cutoff_with_batch_context(
        self,
        connector_config,
        caplog,
    ):
        """max_messages cutoff log includes the batch number where limit is hit."""
        import logging

        connector_config.max_messages = 3
        batch = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(5)]
        receiver = MagicMock()
        receiver.receive_messages.return_value = batch
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any(
            "Reached max_messages limit (3)" in message and "batch 1" in message
            for message in caplog.messages
        )

    def test_logs_final_summary_includes_batch_count(
        self,
        connector_config,
        caplog,
    ):
        """Final summary log includes how many non-empty batches were processed."""
        import logging

        batch1 = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        batch2 = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3, 6)]
        receiver = self._make_receiver([batch1, batch2])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any("2 batch(es)" in message for message in caplog.messages)

    def test_logs_invalid_json_and_dead_letter_counts_when_enabled(
        self,
        connector_config,
        caplog,
    ):
        """Summary log reports invalid JSON outcomes when dead-lettering is enabled."""
        import logging

        connector_config.complete_messages_after_load = True
        invalid = make_mock_message(
            message_id="msg-invalid-dl",
            body="this is not json {{{",
        )
        receiver = self._make_receiver([[invalid]])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any(
            "1 invalid JSON" in message
            and "dead-lettered: 1" in message
            and "retained: 0" in message
            for message in caplog.messages
        )

    def test_logs_invalid_json_and_retained_counts_when_dead_letter_disabled(
        self,
        connector_config,
        caplog,
    ):
        """Summary log reports retained invalid JSON when dead-lettering is disabled."""
        import logging

        connector_config.complete_messages_after_load = False
        invalid = make_mock_message(
            message_id="msg-invalid-retained",
            body="this is not json {{{",
        )
        receiver = self._make_receiver([[invalid]])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any(
            "1 invalid JSON" in message
            and "dead-lettered: 0" in message
            and "retained: 1" in message
            for message in caplog.messages
        )

    def test_logs_final_summary_with_mixed_valid_and_invalid(
        self,
        connector_config,
        caplog,
    ):
        """Final summary reports accepted and invalid outcomes for mixed batches."""
        import logging

        connector_config.complete_messages_after_load = True
        valid_1 = make_mock_message("msg-valid-1", '{"idx": 1}')
        valid_2 = make_mock_message("msg-valid-2", '{"idx": 2}')
        invalid = make_mock_message("msg-invalid", "this is not json {{{")
        receiver = self._make_receiver([[valid_1, valid_2, invalid]])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            drain_messages(receiver, renewer, connector_config)

        assert any(
            "2 message(s)" in message
            and "1 invalid JSON" in message
            and "dead-lettered: 1" in message
            for message in caplog.messages
        )

    def test_respects_max_messages_limit(self, connector_config):
        """Stops receiving after max_messages is reached."""
        batch = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(5)]
        receiver = MagicMock()
        receiver.receive_messages.return_value = batch
        renewer = MagicMock()
        connector_config.max_messages = 5  # from fixture, but let's be explicit

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert len(records) == 5
        # Should not call receive_messages again after hitting limit
        assert receiver.receive_messages.call_count == 1

    def test_registers_each_message_with_renewer(self, connector_config):
        """Each received message is registered with the AutoLockRenewer."""
        msgs = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(3)]
        receiver = self._make_receiver([msgs])
        renewer = MagicMock()

        with disable_run_logger():
            drain_messages(receiver, renewer, connector_config)

        assert renewer.register.call_count == 3

    def test_dead_letter_skipped_when_flag_disabled(self, connector_config, caplog):
        """In non-PROD, invalid JSON messages are NOT dead-lettered; warning logged."""
        import logging

        connector_config.complete_messages_after_load = False
        msg = make_mock_message(
            message_id="msg-bad-json-no-dl",
            body="this is not json {{{",
        )
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with (
            caplog.at_level(logging.WARNING),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
        ):
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert records == []
        assert messages == []
        receiver.dead_letter_message.assert_not_called()
        assert any("msg-bad-json-no-dl" in m for m in caplog.messages)

    def test_dead_letter_called_when_flag_enabled(self, connector_config):
        """In PROD, invalid JSON messages are dead-lettered."""
        connector_config.complete_messages_after_load = True
        msg = make_mock_message(
            message_id="msg-bad-json-dl",
            body="this is not json {{{",
        )
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert records == []
        assert messages == []
        receiver.dead_letter_message.assert_called_once_with(
            msg,
            reason="InvalidJSON",
            error_description="Message body is not valid JSON",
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
            completed, failed = complete_messages(receiver, messages)

        assert completed == 3
        assert failed == 0
        assert receiver.complete_message.call_count == 3

    def test_returns_zero_counts_for_empty_list(self):
        """Returns (0, 0) when messages list is empty."""
        receiver = MagicMock()

        with disable_run_logger():
            completed, failed = complete_messages(receiver, [])

        assert completed == 0
        assert failed == 0

    def test_handles_completion_failure_gracefully(self):
        """Logs failed completions and returns failed count without raising."""
        receiver = MagicMock()
        receiver.complete_message.side_effect = Exception("Lock expired")
        messages = [MagicMock(), MagicMock()]

        with disable_run_logger():
            completed, failed = complete_messages(receiver, messages)

        assert completed == 0
        assert failed == 2
        # Should not have raised

    def test_partial_completion_failure(self):
        """Counts partial successes and failures correctly."""
        receiver = MagicMock()
        # First message succeeds, second fails
        receiver.complete_message.side_effect = [None, Exception("Lock expired")]
        messages = [MagicMock(), MagicMock()]

        with disable_run_logger():
            completed, failed = complete_messages(receiver, messages)

        assert completed == 1
        assert failed == 1


@pytest.mark.unit
class TestDrainMessagesMetadataEdgeCases:
    """Additional tests for metadata enrichment edge cases in drain_messages."""

    def _make_receiver(self, message_batches: list[list]) -> MagicMock:
        receiver = MagicMock()
        receiver.receive_messages.side_effect = [*message_batches, []]
        return receiver

    def test_enriches_enqueued_sequence_number(self, connector_config):
        """Record includes _enqueued_sequence_number from the Service Bus message."""
        msg = make_mock_message(
            message_id="msg-seq",
            body='{"key": "value"}',
        )
        msg.enqueued_sequence_number = 9999
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, _ = drain_messages(receiver, renewer, connector_config)

        assert records[0]["_enqueued_sequence_number"] == 9999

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
        receiver = self._make_receiver([[msg]])
        renewer = MagicMock()

        with disable_run_logger():
            records, _ = drain_messages(receiver, renewer, connector_config)

        props = records[0]["_application_properties"]
        assert props["string_key"] == "already_a_string"
        assert props["bytes_key"] == "bytes_value"
        assert isinstance(props["bytes_key"], str)
        assert props["bytes_name"] == "str_value"
        assert props["bytes_name_bytes_val"] == "bytes_value2"
        assert all(isinstance(k, str) for k in props)

    def test_max_messages_not_exceeded_by_batch_overshoot(self, connector_config):
        """max_messages is never exceeded even when a batch contains more messages."""
        # Batch has 8 messages but max_messages is 5
        batch = [make_mock_message(f"msg-{i}", f'{{"idx": {i}}}') for i in range(8)]
        receiver = MagicMock()
        receiver.receive_messages.return_value = batch
        renewer = MagicMock()
        connector_config.max_messages = 5

        with disable_run_logger():
            records, messages = drain_messages(receiver, renewer, connector_config)

        assert len(records) == 5
        assert len(messages) == 5


@pytest.mark.unit
class TestReceiveAndLoadMessages:
    """Tests for the receive_and_load_messages Prefect task."""

    def test_returns_none_when_subscription_empty(self, connector_config):
        """Returns None without calling pipeline.run when no messages are available."""
        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch("asb.drain_messages", return_value=([], [])),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()

            result = receive_and_load_messages.fn(pipeline, connector_config)

        assert result is None
        pipeline.run.assert_not_called()

    def test_runs_pipeline_when_messages_available(self, connector_config):
        """pipeline.run is called with the dlt source when messages are drained."""
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch("asb.drain_messages", return_value=(records, raw)),
            patch("asb.complete_messages", return_value=(1, 0)),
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
            patch("asb.drain_messages", return_value=(records, raw)),
            patch("asb.complete_messages", return_value=(1, 0)),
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
            patch("asb.drain_messages", return_value=(records, raw)),
            patch("asb.complete_messages", return_value=(1, 0)),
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
        mock_complete = MagicMock(return_value=(1, 0))

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch("asb.drain_messages", return_value=(records, raw)),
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
            patch("asb.drain_messages", return_value=(records, raw)),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.side_effect = RuntimeError("Load failed")

            with pytest.raises(RuntimeError, match="Load failed"):
                receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_not_called()

    def test_messages_not_completed_when_flag_disabled(self, connector_config, caplog):
        """complete_messages is NOT called when flag is False; skip log is emitted."""
        import logging

        connector_config.complete_messages_after_load = False
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()
        mock_complete = MagicMock(return_value=(1, 0))

        with (
            caplog.at_level(logging.INFO),
            patch("asb.get_run_logger", return_value=logging.getLogger("asb")),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch("asb.drain_messages", return_value=(records, raw)),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_not_called()
        assert result == load_info
        assert any("Skipping message completion" in m for m in caplog.messages)
        assert any("DEV" in m for m in caplog.messages)

    def test_messages_completed_when_flag_enabled(self, connector_config):
        """complete_messages IS called when complete_messages_after_load is True."""
        connector_config.complete_messages_after_load = True
        records = [{"payload": {"event": "coupon_created"}, "_message_id": "m1"}]
        raw = [MagicMock()]
        load_info = MagicMock()
        mock_complete = MagicMock(return_value=(1, 0))

        with (
            disable_run_logger(),
            patch("asb.Secret.load") as mock_secret,
            patch("asb.ServiceBusClient.from_connection_string"),
            patch("asb.AutoLockRenewer"),
            patch("asb.drain_messages", return_value=(records, raw)),
            patch("asb.complete_messages", mock_complete),
        ):
            mock_secret.return_value.get.return_value = "Endpoint=sb://mock"
            pipeline = MagicMock()
            pipeline.run.return_value = load_info

            result = receive_and_load_messages.fn(pipeline, connector_config)

        mock_complete.assert_called_once()
        assert result == load_info
