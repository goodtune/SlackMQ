"""Tests for pyslackmq.consumer."""

from __future__ import annotations

import asyncio
import json
import time
from unittest.mock import MagicMock, call, patch

import pytest

from slack_sdk.errors import SlackApiError

from pyslackmq.consumer import Consumer
from pyslackmq.protocol import BrokerMetadata, Delivery
from pyslackmq.reactions import (
    REACTION_ACKED,
    REACTION_CLAIMED,
    REACTION_DELIVERED,
    REACTION_LOCKED,
    REACTION_NACKED,
)


# ── Helpers ──────────────────────────────────────────────────────────


def _make_message(
    ts: str = "1711000001.000001",
    text: str = "hello",
    reactions: list[str] | None = None,
) -> dict:
    msg: dict = {"ts": ts, "text": text}
    if reactions:
        msg["reactions"] = [{"name": r, "count": 1} for r in reactions]
    return msg


def _make_slack_api_error(error: str) -> SlackApiError:
    resp = MagicMock()
    resp.get.return_value = error
    resp.__getitem__ = lambda self, key: error if key == "error" else None
    return SlackApiError(message=error, response=resp)


# ── Init ─────────────────────────────────────────────────────────────


class TestConsumerInit:
    def test_channel_id_passed_directly(self, mock_client: MagicMock):
        c = Consumer(mock_client, "C002")
        assert c._channel == "C002"
        mock_client.conversations_list.assert_not_called()

    def test_channel_name_resolved(self, mock_client_with_channel: MagicMock):
        c = Consumer(mock_client_with_channel, "test-queue")
        assert c._channel == "C002"

    def test_unknown_channel_raises(self, mock_client: MagicMock):
        with pytest.raises(ValueError, match="Channel not found"):
            Consumer(mock_client, "nonexistent")


# ── _get_eligible_messages ───────────────────────────────────────────


class TestGetEligibleMessages:
    def test_message_with_only_package_is_eligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["package"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 1

    def test_message_without_package_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["tada"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_no_reactions_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message()]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_eyes_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["package", "eyes"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_lock_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["package", "lock"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_ack_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["package", "+1"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_nack_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["package", "-1"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_skull_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(reactions=["package", "skull"])]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_message_with_redelivered_is_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [
                _make_message(reactions=["package", "arrows_counterclockwise"])
            ]
        }
        c = Consumer(mock_client, "C002")
        assert len(c._get_eligible_messages()) == 0

    def test_mixed_eligible_and_ineligible(self, mock_client: MagicMock):
        mock_client.conversations_history.return_value = {
            "messages": [
                _make_message(ts="1.1", reactions=["package"]),
                _make_message(ts="1.2", reactions=["package", "eyes"]),
                _make_message(ts="1.3", reactions=["package"]),
            ]
        }
        c = Consumer(mock_client, "C002")
        eligible = c._get_eligible_messages()
        assert len(eligible) == 2
        assert {m["ts"] for m in eligible} == {"1.1", "1.3"}


# ── _parse_broker_metadata ───────────────────────────────────────────


class TestParseBrokerMetadata:
    def test_parses_metadata_reply(self, mock_client: MagicMock):
        meta = BrokerMetadata(source_channel="C001", source_ts="1.0", attempt=2)
        mock_client.conversations_replies.return_value = {
            "messages": [
                {"ts": "1.1", "text": "original"},
                {"ts": "1.2", "text": meta.to_json()},
            ]
        }
        c = Consumer(mock_client, "C002")
        result = c._parse_broker_metadata("1.1")
        assert result is not None
        assert result.source_channel == "C001"
        assert result.source_ts == "1.0"
        assert result.attempt == 2

    def test_returns_none_when_no_metadata(self, mock_client: MagicMock):
        mock_client.conversations_replies.return_value = {
            "messages": [
                {"ts": "1.1", "text": "original"},
                {"ts": "1.2", "text": "just a regular reply"},
            ]
        }
        c = Consumer(mock_client, "C002")
        assert c._parse_broker_metadata("1.1") is None

    def test_skips_non_json_replies(self, mock_client: MagicMock):
        meta = BrokerMetadata(source_channel="C001", source_ts="1.0", attempt=1)
        mock_client.conversations_replies.return_value = {
            "messages": [
                {"ts": "1.1", "text": "not json"},
                {"ts": "1.2", "text": '{"no_smq_meta": true}'},
                {"ts": "1.3", "text": meta.to_json()},
            ]
        }
        c = Consumer(mock_client, "C002")
        result = c._parse_broker_metadata("1.1")
        assert result is not None
        assert result.source_channel == "C001"


# ── _wait_for_lock ───────────────────────────────────────────────────


class TestWaitForLock:
    def test_lock_appears_immediately(self, mock_client: MagicMock):
        mock_client.reactions_get.return_value = {
            "message": {"reactions": [{"name": "lock", "count": 1}]}
        }
        c = Consumer(mock_client, "C002")
        assert c._wait_for_lock("1.1", timeout=5.0) is True

    def test_lock_appears_after_delay(self, mock_client: MagicMock):
        """Simulate :lock: arriving on the second poll."""
        mock_client.reactions_get.side_effect = [
            {"message": {"reactions": [{"name": "eyes", "count": 1}]}},
            {
                "message": {
                    "reactions": [
                        {"name": "eyes", "count": 1},
                        {"name": "lock", "count": 1},
                    ]
                }
            },
        ]
        c = Consumer(mock_client, "C002")
        with patch("pyslackmq.consumer.time") as mock_time:
            # First call to monotonic() returns 0 (before deadline check),
            # second returns 0.5 (still within timeout), third returns 11 (past timeout)
            # But we need lock to appear on second iteration.
            call_count = 0

            def fake_monotonic():
                nonlocal call_count
                call_count += 1
                # Returns increasing values; stays within timeout for 2 iterations
                return call_count * 0.1

            mock_time.monotonic = fake_monotonic
            mock_time.sleep = MagicMock()
            assert c._wait_for_lock("1.1", timeout=5.0) is True

    def test_lock_timeout(self, mock_client: MagicMock):
        mock_client.reactions_get.return_value = {
            "message": {"reactions": [{"name": "eyes", "count": 1}]}
        }
        c = Consumer(mock_client, "C002")
        with patch("pyslackmq.consumer.time") as mock_time:
            call_count = 0

            def fake_monotonic():
                nonlocal call_count
                call_count += 1
                # First call sets deadline, subsequent calls exceed it quickly.
                if call_count == 1:
                    return 0.0
                return 20.0  # Way past any timeout

            mock_time.monotonic = fake_monotonic
            mock_time.sleep = MagicMock()
            assert c._wait_for_lock("1.1", timeout=10.0) is False

    def test_slack_api_error_during_poll(self, mock_client: MagicMock):
        """SlackApiError during reactions.get is caught and retried."""
        error = _make_slack_api_error("internal_error")
        mock_client.reactions_get.side_effect = [
            error,
            {"message": {"reactions": [{"name": "lock", "count": 1}]}},
        ]
        c = Consumer(mock_client, "C002")
        with patch("pyslackmq.consumer.time") as mock_time:
            call_count = 0

            def fake_monotonic():
                nonlocal call_count
                call_count += 1
                return call_count * 0.1

            mock_time.monotonic = fake_monotonic
            mock_time.sleep = MagicMock()
            assert c._wait_for_lock("1.1", timeout=5.0) is True


# ── Claim protocol ───────────────────────────────────────────────────


class TestClaimMessage:
    def test_claim_succeeds(self, mock_client: MagicMock):
        c = Consumer(mock_client, "C002")
        assert c._claim_message("1.1") is True
        mock_client.reactions_add.assert_called_once_with(
            channel="C002", name="eyes", timestamp="1.1"
        )

    def test_claim_already_reacted(self, mock_client: MagicMock):
        mock_client.reactions_add.side_effect = _make_slack_api_error("already_reacted")
        c = Consumer(mock_client, "C002")
        assert c._claim_message("1.1") is False

    def test_claim_other_error_propagates(self, mock_client: MagicMock):
        mock_client.reactions_add.side_effect = _make_slack_api_error("channel_not_found")
        c = Consumer(mock_client, "C002")
        with pytest.raises(SlackApiError):
            c._claim_message("1.1")


# ── ACK / NACK ───────────────────────────────────────────────────────


class TestAckNack:
    def test_ack_adds_thumbsup(self, mock_client: MagicMock):
        c = Consumer(mock_client, "C002")
        c._ack("1.1")
        mock_client.reactions_add.assert_called_once_with(
            channel="C002", name="+1", timestamp="1.1"
        )

    def test_nack_adds_thumbsdown(self, mock_client: MagicMock):
        c = Consumer(mock_client, "C002")
        c._nack("1.1")
        mock_client.reactions_add.assert_called_once_with(
            channel="C002", name="-1", timestamp="1.1"
        )

    def test_delivery_ack_delegates_to_consumer(self, mock_client: MagicMock):
        c = Consumer(mock_client, "C002")
        d = Delivery(text="hi", slack_ts="1.1", _consumer=c)
        d.ack()
        mock_client.reactions_add.assert_called_once_with(
            channel="C002", name="+1", timestamp="1.1"
        )

    def test_delivery_nack_delegates_to_consumer(self, mock_client: MagicMock):
        c = Consumer(mock_client, "C002")
        d = Delivery(text="hi", slack_ts="1.1", _consumer=c)
        d.nack()
        mock_client.reactions_add.assert_called_once_with(
            channel="C002", name="-1", timestamp="1.1"
        )


# ── consume (integration-ish) ────────────────────────────────────────


class TestConsume:
    def test_consume_processes_eligible_message(self, mock_client: MagicMock):
        """Full claim pipeline: eligible -> eyes -> lock -> handler -> ack."""
        meta = BrokerMetadata(source_channel="C001", source_ts="1.0", attempt=1)

        # conversations_history returns one eligible message.
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(ts="1.1", reactions=["package"])]
        }

        # reactions_add succeeds (claim).
        mock_client.reactions_add.return_value = {"ok": True}

        # reactions_get returns lock on first poll.
        mock_client.reactions_get.return_value = {
            "message": {
                "reactions": [
                    {"name": "eyes", "count": 1},
                    {"name": "lock", "count": 1},
                ]
            }
        }

        # conversations_replies returns broker metadata.
        mock_client.conversations_replies.return_value = {
            "messages": [
                {"ts": "1.1", "text": "hello"},
                {"ts": "1.2", "text": meta.to_json()},
            ]
        }

        received: list[Delivery] = []

        def handler(delivery: Delivery):
            received.append(delivery)
            delivery.ack()

        c = Consumer(mock_client, "C002")

        # Patch time.sleep so the loop runs once then we break out.
        call_count = 0

        def fake_sleep(seconds):
            nonlocal call_count
            call_count += 1
            if call_count >= 1:
                raise KeyboardInterrupt("stop test loop")

        with patch("pyslackmq.consumer.time") as mock_time:
            mock_time.sleep = fake_sleep
            mock_time.monotonic = time.monotonic

            with pytest.raises(KeyboardInterrupt):
                c.consume(handler, poll_interval=0.01)

        assert len(received) == 1
        assert received[0].text == "hello"
        assert received[0].topic_channel == "C001"
        assert received[0].topic_ts == "1.0"
        assert received[0].attempt == 1

    def test_consume_skips_when_claim_fails(self, mock_client: MagicMock):
        """If another consumer already claimed, skip the message."""
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(ts="1.1", reactions=["package"])]
        }
        mock_client.reactions_add.side_effect = _make_slack_api_error("already_reacted")

        received: list[Delivery] = []

        def handler(delivery: Delivery):
            received.append(delivery)
            delivery.ack()

        c = Consumer(mock_client, "C002")

        call_count = 0

        def fake_sleep(seconds):
            nonlocal call_count
            call_count += 1
            if call_count >= 1:
                raise KeyboardInterrupt("stop")

        with patch("pyslackmq.consumer.time") as mock_time:
            mock_time.sleep = fake_sleep
            mock_time.monotonic = time.monotonic
            with pytest.raises(KeyboardInterrupt):
                c.consume(handler, poll_interval=0.01)

        assert len(received) == 0

    def test_consume_skips_when_lock_timeout(self, mock_client: MagicMock):
        """If the broker never confirms with :lock:, skip."""
        mock_client.conversations_history.return_value = {
            "messages": [_make_message(ts="1.1", reactions=["package"])]
        }
        mock_client.reactions_add.return_value = {"ok": True}
        # reactions_get never returns lock.
        mock_client.reactions_get.return_value = {
            "message": {"reactions": [{"name": "eyes", "count": 1}]}
        }

        received: list[Delivery] = []

        def handler(delivery: Delivery):
            received.append(delivery)

        c = Consumer(mock_client, "C002")

        outer_count = 0

        def fake_sleep(seconds):
            nonlocal outer_count
            outer_count += 1
            if outer_count >= 1:
                raise KeyboardInterrupt("stop")

        lock_call = 0

        def fake_monotonic():
            nonlocal lock_call
            lock_call += 1
            if lock_call == 1:
                return 0.0
            # Immediately expire the timeout
            return 100.0

        with patch("pyslackmq.consumer.time") as mock_time:
            mock_time.sleep = fake_sleep
            mock_time.monotonic = fake_monotonic
            with pytest.raises(KeyboardInterrupt):
                c.consume(handler, poll_interval=0.01)

        assert len(received) == 0


# ── consume_async ────────────────────────────────────────────────────


class TestConsumeAsync:
    @pytest.mark.asyncio
    async def test_consume_async_processes_message(self, mock_client: MagicMock):
        meta = BrokerMetadata(source_channel="C001", source_ts="1.0", attempt=1)

        mock_client.conversations_history.return_value = {
            "messages": [_make_message(ts="1.1", reactions=["package"])]
        }
        mock_client.reactions_add.return_value = {"ok": True}
        mock_client.reactions_get.return_value = {
            "message": {
                "reactions": [
                    {"name": "eyes", "count": 1},
                    {"name": "lock", "count": 1},
                ]
            }
        }
        mock_client.conversations_replies.return_value = {
            "messages": [
                {"ts": "1.1", "text": "hello"},
                {"ts": "1.2", "text": meta.to_json()},
            ]
        }

        received: list[Delivery] = []

        async def handler(delivery: Delivery):
            received.append(delivery)
            delivery.ack()

        c = Consumer(mock_client, "C002")

        call_count = 0
        original_sleep = asyncio.sleep

        async def fake_async_sleep(seconds):
            nonlocal call_count
            call_count += 1
            if call_count >= 1:
                raise KeyboardInterrupt("stop")

        with patch("pyslackmq.consumer.asyncio.sleep", fake_async_sleep), \
             patch("pyslackmq.consumer.time") as mock_time:
            mock_time.monotonic = time.monotonic
            mock_time.sleep = MagicMock()
            with pytest.raises(KeyboardInterrupt):
                await c.consume_async(handler, poll_interval=0.01)

        assert len(received) == 1
        assert received[0].text == "hello"
