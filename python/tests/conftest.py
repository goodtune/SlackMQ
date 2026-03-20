"""Shared test fixtures for the SlackMQ Python SDK tests."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from slack_sdk import WebClient


@pytest.fixture()
def mock_client() -> MagicMock:
    """Return a ``MagicMock`` that behaves like a ``slack_sdk.WebClient``."""
    client = MagicMock(spec=WebClient)
    # Default: conversations_list returns no channels (no pagination).
    client.conversations_list.return_value = {
        "channels": [],
        "response_metadata": {"next_cursor": ""},
    }
    return client


@pytest.fixture()
def mock_client_with_channel(mock_client: MagicMock) -> MagicMock:
    """A mock client whose ``conversations_list`` knows about ``#test-queue``."""
    mock_client.conversations_list.return_value = {
        "channels": [
            {"id": "C001", "name": "test-topic"},
            {"id": "C002", "name": "test-queue"},
        ],
        "response_metadata": {"next_cursor": ""},
    }
    return mock_client
