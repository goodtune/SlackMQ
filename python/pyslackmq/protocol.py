"""Wire-level protocol helpers for SlackMQ.

BrokerMetadata is carried in a thread reply on each queue message. It tells
consumers which topic channel the message originated from, the original
timestamp, and the delivery attempt number.

Delivery is the unit of work handed to a consumer handler.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyslackmq.consumer import Consumer


@dataclass
class BrokerMetadata:
    """Metadata posted by the broker as a thread reply (``smq_meta``)."""

    source_channel: str
    source_ts: str
    attempt: int
    replay: bool = False
    dead_lettered: bool = False
    reason: str = ""

    @classmethod
    def from_json(cls, text: str) -> BrokerMetadata:
        """Deserialise from the JSON body of a thread reply.

        Raises ValueError if the JSON does not contain the ``smq_meta`` flag.
        """
        data = json.loads(text)
        if not data.get("smq_meta"):
            raise ValueError("not a broker metadata message (missing smq_meta flag)")
        return cls(
            source_channel=data["source_channel"],
            source_ts=data["source_ts"],
            attempt=data.get("attempt", 1),
            replay=data.get("replay", False),
            dead_lettered=data.get("dead_lettered", False),
            reason=data.get("reason", ""),
        )

    def to_json(self) -> str:
        """Serialise to JSON for posting as a thread reply."""
        payload: dict = {
            "smq_meta": True,
            "source_channel": self.source_channel,
            "source_ts": self.source_ts,
            "attempt": self.attempt,
        }
        if self.replay:
            payload["replay"] = True
        if self.dead_lettered:
            payload["dead_lettered"] = True
        if self.reason:
            payload["reason"] = self.reason
        return json.dumps(payload)


@dataclass
class Delivery:
    """A message delivered to a consumer handler."""

    text: str
    blocks: list[dict] = field(default_factory=list)
    files: list[dict] = field(default_factory=list)
    slack_ts: str = ""
    topic_ts: str = ""
    attempt: int = 1
    topic_channel: str = ""
    _consumer: Consumer | None = field(default=None, repr=False)

    def ack(self) -> None:
        """Acknowledge successful processing. Adds :thumbsup:."""
        if self._consumer is None:
            raise RuntimeError("Delivery not bound to a consumer")
        self._consumer._ack(self.slack_ts)

    def nack(self) -> None:
        """Negative acknowledge. Adds :thumbsdown:."""
        if self._consumer is None:
            raise RuntimeError("Delivery not bound to a consumer")
        self._consumer._nack(self.slack_ts)
