"""SlackMQ Publisher — posts messages to a topic channel."""

from __future__ import annotations

from slack_sdk import WebClient


class Publisher:
    """Thin wrapper around ``chat.postMessage`` for a single topic channel."""

    def __init__(self, client: WebClient, channel: str) -> None:
        """Create a publisher.

        Parameters
        ----------
        client:
            An authenticated ``slack_sdk.WebClient``.
        channel:
            A Slack channel ID (``"C0123ABCD"``) or human-readable name
            (``"deployments"``).  If a name is given it is resolved via
            ``conversations.list``.
        """
        self._client = client
        self._channel = self._resolve_channel(channel)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def publish(self, text: str, blocks: list[dict] | None = None) -> str:
        """Post a message to the topic channel.

        Returns the Slack message timestamp (``ts``).
        """
        kwargs: dict = {
            "channel": self._channel,
            "text": text,
        }
        if blocks is not None:
            kwargs["blocks"] = blocks
        response = self._client.chat_postMessage(**kwargs)
        return response["ts"]

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _resolve_channel(self, name_or_id: str) -> str:
        """Resolve a channel name to its ID.

        If *name_or_id* already looks like a channel ID (starts with ``C``
        or ``G``) it is returned as-is.
        """
        if name_or_id.startswith(("C", "G")):
            return name_or_id

        # Strip leading '#' if present.
        name = name_or_id.lstrip("#")

        cursor = None
        while True:
            kwargs: dict = {"limit": 200, "types": "public_channel,private_channel"}
            if cursor:
                kwargs["cursor"] = cursor
            response = self._client.conversations_list(**kwargs)
            for ch in response.get("channels", []):
                if ch["name"] == name:
                    return ch["id"]
            cursor = response.get("response_metadata", {}).get("next_cursor")
            if not cursor:
                break

        raise ValueError(f"Channel not found: {name_or_id}")
