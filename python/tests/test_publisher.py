"""Tests for pyslackmq.publisher."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from pyslackmq.publisher import Publisher


class TestPublisherInit:
    def test_channel_id_passed_directly(self, mock_client: MagicMock):
        pub = Publisher(mock_client, "C001")
        assert pub._channel == "C001"
        mock_client.conversations_list.assert_not_called()

    def test_channel_name_resolved(self, mock_client_with_channel: MagicMock):
        pub = Publisher(mock_client_with_channel, "test-topic")
        assert pub._channel == "C001"

    def test_channel_name_with_hash_resolved(self, mock_client_with_channel: MagicMock):
        pub = Publisher(mock_client_with_channel, "#test-topic")
        assert pub._channel == "C001"

    def test_unknown_channel_name_raises(self, mock_client: MagicMock):
        with pytest.raises(ValueError, match="Channel not found"):
            Publisher(mock_client, "nonexistent")


class TestPublish:
    def test_publish_text(self, mock_client: MagicMock):
        mock_client.chat_postMessage.return_value = {"ts": "1711000001.000001"}
        pub = Publisher(mock_client, "C001")

        ts = pub.publish("Hello world")

        assert ts == "1711000001.000001"
        mock_client.chat_postMessage.assert_called_once_with(
            channel="C001",
            text="Hello world",
        )

    def test_publish_with_blocks(self, mock_client: MagicMock):
        mock_client.chat_postMessage.return_value = {"ts": "1711000002.000002"}
        pub = Publisher(mock_client, "C001")

        blocks = [{"type": "section", "text": {"type": "mrkdwn", "text": "*bold*"}}]
        ts = pub.publish("fallback text", blocks=blocks)

        assert ts == "1711000002.000002"
        mock_client.chat_postMessage.assert_called_once_with(
            channel="C001",
            text="fallback text",
            blocks=blocks,
        )

    def test_publish_without_blocks_omits_key(self, mock_client: MagicMock):
        mock_client.chat_postMessage.return_value = {"ts": "1.1"}
        pub = Publisher(mock_client, "C001")
        pub.publish("text only")

        call_kwargs = mock_client.chat_postMessage.call_args.kwargs
        assert "blocks" not in call_kwargs


class TestPublisherChannelResolution:
    def test_pagination(self, mock_client: MagicMock):
        """conversations_list is called with cursor when paginating."""
        mock_client.conversations_list.side_effect = [
            {
                "channels": [{"id": "C000", "name": "other"}],
                "response_metadata": {"next_cursor": "cursor_abc"},
            },
            {
                "channels": [{"id": "C999", "name": "target"}],
                "response_metadata": {"next_cursor": ""},
            },
        ]
        pub = Publisher(mock_client, "target")
        assert pub._channel == "C999"
        assert mock_client.conversations_list.call_count == 2
