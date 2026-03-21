"""Tests for pyslackmq.protocol."""

import json

import pytest

from pyslackmq.protocol import BrokerMetadata, Delivery


# ── BrokerMetadata ───────────────────────────────────────────────────


class TestBrokerMetadata:
    def test_round_trip_minimal(self):
        meta = BrokerMetadata(source_channel="C001", source_ts="1711000001.000001", attempt=1)
        restored = BrokerMetadata.from_json(meta.to_json())
        assert restored.source_channel == "C001"
        assert restored.source_ts == "1711000001.000001"
        assert restored.attempt == 1
        assert restored.replay is False
        assert restored.dead_lettered is False
        assert restored.reason == ""

    def test_round_trip_full(self):
        meta = BrokerMetadata(
            source_channel="C042",
            source_ts="1711000099.000099",
            attempt=3,
            replay=True,
            dead_lettered=True,
            reason="max attempts exceeded",
        )
        restored = BrokerMetadata.from_json(meta.to_json())
        assert restored.source_channel == "C042"
        assert restored.source_ts == "1711000099.000099"
        assert restored.attempt == 3
        assert restored.replay is True
        assert restored.dead_lettered is True
        assert restored.reason == "max attempts exceeded"

    def test_to_json_contains_smq_meta_flag(self):
        meta = BrokerMetadata(source_channel="C001", source_ts="1.1", attempt=1)
        data = json.loads(meta.to_json())
        assert data["smq_meta"] is True

    def test_to_json_omits_false_optionals(self):
        meta = BrokerMetadata(source_channel="C001", source_ts="1.1", attempt=1)
        data = json.loads(meta.to_json())
        assert "replay" not in data
        assert "dead_lettered" not in data
        assert "reason" not in data

    def test_from_json_defaults(self):
        raw = json.dumps({
            "smq_meta": True,
            "source_channel": "C001",
            "source_ts": "1.1",
        })
        meta = BrokerMetadata.from_json(raw)
        assert meta.attempt == 1
        assert meta.replay is False
        assert meta.dead_lettered is False
        assert meta.reason == ""

    def test_from_json_invalid_json_raises(self):
        with pytest.raises(json.JSONDecodeError):
            BrokerMetadata.from_json("not json")

    def test_from_json_missing_field_raises(self):
        with pytest.raises(KeyError):
            BrokerMetadata.from_json(json.dumps({"smq_meta": True}))


# ── Delivery ─────────────────────────────────────────────────────────


class TestDelivery:
    def test_creation(self):
        d = Delivery(
            text="hello",
            blocks=[{"type": "section"}],
            files=[{"id": "F01"}],
            slack_ts="1.1",
            topic_ts="1.2",
            attempt=2,
            topic_channel="C001",
        )
        assert d.text == "hello"
        assert d.blocks == [{"type": "section"}]
        assert d.files == [{"id": "F01"}]
        assert d.slack_ts == "1.1"
        assert d.topic_ts == "1.2"
        assert d.attempt == 2
        assert d.topic_channel == "C001"

    def test_defaults(self):
        d = Delivery(text="hi")
        assert d.blocks == []
        assert d.files == []
        assert d.slack_ts == ""
        assert d.topic_ts == ""
        assert d.attempt == 1
        assert d.topic_channel == ""
        assert d._consumer is None

    def test_ack_without_consumer_raises(self):
        d = Delivery(text="hi")
        with pytest.raises(RuntimeError, match="not bound to a consumer"):
            d.ack()

    def test_nack_without_consumer_raises(self):
        d = Delivery(text="hi")
        with pytest.raises(RuntimeError, match="not bound to a consumer"):
            d.nack()
