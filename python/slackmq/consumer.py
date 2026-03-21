"""SlackMQ Consumer — polls a queue channel and processes deliveries."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Awaitable, Callable

from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

from slackmq.protocol import BrokerMetadata, Delivery
from slackmq.reactions import (
    REACTION_ACKED,
    REACTION_CLAIMED,
    REACTION_DELIVERED,
    REACTION_LOCKED,
    REACTION_NACKED,
    INELIGIBLE_REACTIONS,
)


class Consumer:
    """Polls a Slack queue channel for messages and dispatches them to a handler."""

    def __init__(self, client: WebClient, channel: str) -> None:
        self._client = client
        self._channel = self._resolve_channel(channel)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def consume(
        self,
        handler: Callable[[Delivery], None],
        poll_interval: float = 2.0,
    ) -> None:
        """Blocking poll loop.

        For each eligible message the consumer:
        1. Adds ``:eyes:`` — if ``already_reacted`` another consumer won; skip.
        2. Waits for ``:lock:`` from the broker (up to 10 s).
        3. On ``:lock:`` — invokes *handler*; the handler **must** call
           ``delivery.ack()`` or ``delivery.nack()``.
        """
        while True:
            messages = self._get_eligible_messages()
            for msg in messages:
                self._process_message(msg, handler)
            time.sleep(poll_interval)

    async def consume_async(
        self,
        handler: Callable[[Delivery], Awaitable[None]],
        poll_interval: float = 2.0,
    ) -> None:
        """Async variant of :meth:`consume`."""
        while True:
            messages = self._get_eligible_messages()
            for msg in messages:
                await self._process_message_async(msg, handler)
            await asyncio.sleep(poll_interval)

    # ------------------------------------------------------------------
    # ACK / NACK helpers (called by Delivery)
    # ------------------------------------------------------------------

    def _ack(self, message_ts: str) -> None:
        """Add :thumbsup: reaction."""
        self._client.reactions_add(
            channel=self._channel,
            name=REACTION_ACKED,
            timestamp=message_ts,
        )

    def _nack(self, message_ts: str) -> None:
        """Add :thumbsdown: reaction."""
        self._client.reactions_add(
            channel=self._channel,
            name=REACTION_NACKED,
            timestamp=message_ts,
        )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _resolve_channel(self, name_or_id: str) -> str:
        """Resolve a channel name to its ID."""
        if name_or_id.startswith(("C", "G")):
            return name_or_id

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

    def _get_eligible_messages(self) -> list[dict]:
        """Return queue messages eligible for consumption.

        A message is eligible when it carries ``:package:`` and none of the
        ineligible reactions (``:eyes:``, ``:lock:``, ``:+1:``, ``:-1:``,
        ``:skull:``, ``:arrows_counterclockwise:``).
        """
        response = self._client.conversations_history(channel=self._channel)
        messages = response.get("messages", [])

        eligible: list[dict] = []
        for msg in messages:
            reactions = self._extract_reaction_names(msg)
            if REACTION_DELIVERED not in reactions:
                continue
            if any(r in INELIGIBLE_REACTIONS for r in reactions):
                continue
            eligible.append(msg)

        return eligible

    def _parse_broker_metadata(self, message_ts: str) -> BrokerMetadata | None:
        """Read thread replies to find broker metadata."""
        response = self._client.conversations_replies(
            channel=self._channel,
            ts=message_ts,
        )
        for reply in response.get("messages", []):
            text = reply.get("text", "")
            try:
                data = json.loads(text)
                if data.get("smq_meta"):
                    return BrokerMetadata.from_json(text)
            except (json.JSONDecodeError, KeyError):
                continue
        return None

    def _wait_for_lock(self, message_ts: str, timeout: float = 10.0) -> bool:
        """Poll reactions until ``:lock:`` appears or *timeout* elapses."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                response = self._client.reactions_get(
                    channel=self._channel,
                    timestamp=message_ts,
                )
            except SlackApiError:
                time.sleep(0.5)
                continue
            msg = response.get("message", {})
            reactions = self._extract_reaction_names(msg)
            if REACTION_LOCKED in reactions:
                return True
            time.sleep(0.5)
        return False

    def _claim_message(self, message_ts: str) -> bool:
        """Attempt to claim a message by adding ``:eyes:``.

        Returns ``True`` if the claim succeeded (no ``already_reacted``
        error), ``False`` otherwise.
        """
        try:
            self._client.reactions_add(
                channel=self._channel,
                name=REACTION_CLAIMED,
                timestamp=message_ts,
            )
            return True
        except SlackApiError as exc:
            if exc.response.get("error") == "already_reacted":
                return False
            raise

    def _build_delivery(self, msg: dict, meta: BrokerMetadata | None) -> Delivery:
        """Construct a :class:`Delivery` from a raw Slack message dict."""
        return Delivery(
            text=msg.get("text", ""),
            blocks=msg.get("blocks", []),
            files=msg.get("files", []),
            slack_ts=msg.get("ts", ""),
            topic_ts=meta.source_ts if meta else "",
            attempt=meta.attempt if meta else 1,
            topic_channel=meta.source_channel if meta else "",
            _consumer=self,
        )

    def _process_message(
        self,
        msg: dict,
        handler: Callable[[Delivery], None],
    ) -> None:
        ts = msg.get("ts", "")
        if not self._claim_message(ts):
            return
        if not self._wait_for_lock(ts):
            # Clean up :eyes: so the message becomes eligible again
            try:
                self._client.reactions_remove(
                    channel=self._channel_id,
                    timestamp=ts,
                    name="eyes",
                )
            except Exception:
                pass  # Best effort cleanup
            return
        meta = self._parse_broker_metadata(ts)
        delivery = self._build_delivery(msg, meta)
        handler(delivery)

    async def _process_message_async(
        self,
        msg: dict,
        handler: Callable[[Delivery], Awaitable[None]],
    ) -> None:
        ts = msg.get("ts", "")
        if not self._claim_message(ts):
            return
        if not self._wait_for_lock(ts):
            try:
                self._client.reactions_remove(
                    channel=self._channel_id,
                    timestamp=ts,
                    name="eyes",
                )
            except Exception:
                pass
            return
        meta = self._parse_broker_metadata(ts)
        delivery = self._build_delivery(msg, meta)
        await handler(delivery)

    # ------------------------------------------------------------------
    # Utility
    # ------------------------------------------------------------------

    @staticmethod
    def _extract_reaction_names(msg: dict) -> list[str]:
        """Extract flat list of reaction names from a Slack message dict."""
        return [r["name"] for r in msg.get("reactions", [])]
