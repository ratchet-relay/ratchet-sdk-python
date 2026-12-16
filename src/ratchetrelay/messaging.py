"""Messages and their ids, and subscriptions."""

from __future__ import annotations

import builtins
import enum
import hashlib
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, NoReturn

if TYPE_CHECKING:
    from ._impl.subscription import Consumer
    from ._native import types as t
    from .client import NodeAddress

_ID_BYTES = 16
# Hashed before the parts in MessageId.from_parts: version 1 of the algorithm.
_FROM_PARTS_TAG = b"ratchet.message-id.v1"


class MessageId:
    """The 16-byte id of a message, which the server uses as its idempotency key.

    A message whose id the topic already holds is not stored again: the publish returns
    PublishResult.DUPLICATE. The caller chooses the id, so a message sent again after a failure
    keeps it. Never all zeros. Immutable and hashable.
    """

    __slots__ = ("_raw",)
    _raw: builtins.bytes

    def __init__(self, raw: builtins.bytes) -> None:
        if not isinstance(raw, builtins.bytes):
            raise TypeError(f"a message id is made from bytes, not {type(raw).__name__}")

        if len(raw) != _ID_BYTES:
            raise ValueError(f"a message id has 16 bytes, not {len(raw)}")

        if not any(raw):
            raise ValueError("a message id must not be all zeros")

        object.__setattr__(self, "_raw", raw)

    @classmethod
    def random(cls) -> MessageId:
        """A new random id: a UUID version 4."""
        return cls(uuid.uuid4().bytes)

    @classmethod
    def from_uuid(cls, value: uuid.UUID) -> MessageId:
        """The id of a UUID: its 16 bytes, most significant first. Not the nil UUID."""
        return cls(value.bytes)

    @classmethod
    def from_bytes(cls, raw: builtins.bytes) -> MessageId:
        """The id of 16 bytes, not all zero."""
        return cls(raw)

    @classmethod
    def from_parts(cls, *parts: str) -> MessageId:
        """A stable id from the parts that identify a message, such as an order number and an
        event name, so that a process that starts again sends the same id for the same event.

        Equal parts give equal ids in every Ratchet SDK. The input of a SHA-256 is the UTF-8 bytes
        of ``ratchet.message-id.v1``, then for each part its UTF-8 length as a 4-byte little-endian
        unsigned integer and its UTF-8 bytes. The id is the first 16 bytes of the hash, made a UUID
        version 8 (RFC 9562). Text is not normalized: another Unicode normal form gives another id.
        """
        if not parts:
            raise ValueError("MessageId.from_parts needs at least one part")

        sha = hashlib.sha256(_FROM_PARTS_TAG)

        for i, part in enumerate(parts):
            if not isinstance(part, str):
                raise TypeError(f"part {i} is {type(part).__name__}, not str")

            # A lone surrogate becomes "?", as Java's UTF-8 encoder writes it.
            data = part.encode("utf-8", "replace")
            sha.update(len(data).to_bytes(4, "little"))
            sha.update(data)

        raw = bytearray(sha.digest()[:_ID_BYTES])
        raw[6] = (raw[6] & 0x0F) | 0x80
        raw[8] = (raw[8] & 0x3F) | 0x80
        return cls(builtins.bytes(raw))

    @property
    def uuid(self) -> uuid.UUID:
        """The id as a UUID."""
        return uuid.UUID(bytes=self._raw)

    def __setattr__(self, name: str, value: Any) -> NoReturn:
        raise AttributeError("a MessageId cannot be changed")

    def __eq__(self, other: object) -> bool:
        return isinstance(other, MessageId) and self._raw == other._raw

    def __hash__(self) -> int:
        return hash(self._raw)

    def __str__(self) -> str:
        return str(uuid.UUID(bytes=self._raw))

    def __repr__(self) -> str:
        return f"MessageId('{self}')"

    def __reduce__(self) -> tuple[type[MessageId], tuple[builtins.bytes]]:
        return MessageId, (self._raw,)

    # Last, so that the name bytes in the annotations above means the built-in type.
    @property
    def bytes(self) -> builtins.bytes:
        """The 16 bytes of the id."""
        return self._raw


@dataclass(frozen=True, slots=True)
class OutgoingMessage:
    """A message to publish: its id and its value. The value is kept as given, not copied."""

    id: MessageId
    value: bytes

    def __post_init__(self) -> None:
        if not isinstance(self.id, MessageId):
            raise TypeError(f"id must be a MessageId, not {type(self.id).__name__}")

        if not isinstance(self.value, bytes):
            raise TypeError(f"value must be bytes, not {type(self.value).__name__}")


class PublishResult(enum.Enum):
    """What the server did with a published message."""

    PUBLISHED = "published"
    """The message is stored."""

    DUPLICATE = "duplicate"
    """The topic already holds a message with this id: the first one stays."""


class Start(enum.Enum):
    """Where a subscription name with no usable place starts: one never acknowledged, or one whose
    next message retention deleted. A name with a usable place opens there whatever the start."""

    RESUME = "resume"
    """At the first message kept. A place that retention deleted is refused
    (CURSOR_BEHIND_RETENTION): subscribe again with EARLIEST or LATEST to skip it."""

    EARLIEST = "earliest"
    """At the first message kept: the deleted ones are skipped."""

    LATEST = "latest"
    """After the last message: only new ones come."""


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    """A message as a subscription delivers it. The value is copied out of the library once, when
    the batch arrives."""

    sequence: int
    """The place of the message in the topic, from 1."""
    commit_time: datetime
    """When the server committed it (UTC)."""
    message_id: MessageId
    value: bytes
    schema_version: int
    """The schema version (payload tag) the message was published with, 0 for none."""
    redelivered: bool
    """The serving node sent this message before: it may already have been processed."""
    transaction_start: bool
    """The first message of its transaction."""
    transaction_end: bool
    """The last message of its transaction."""

    def __post_init__(self) -> None:
        if not isinstance(self.message_id, MessageId):
            raise TypeError(f"message_id must be a MessageId, not {type(self.message_id).__name__}")

        if not isinstance(self.value, bytes):
            raise TypeError(f"value must be bytes, not {type(self.value).__name__}")

        if not isinstance(self.commit_time, datetime) or self.commit_time.tzinfo is None:
            raise TypeError("commit_time must be an aware datetime")

        if self.sequence < 1:
            raise ValueError(f"a sequence starts at 1, not {self.sequence}")


class Batch:
    """The messages of one delivery, in sequence order, never empty. Acknowledging is cumulative:
    it covers every earlier message of the subscription too.

    An acknowledgment is sent, not confirmed: after a failure of the server or the connection the
    messages can come again. A batch from before a reconnect or a seek is no longer acknowledged:
    ack() then sends nothing, and its messages come again or the seek moved past them.
    """

    __slots__ = ("_c", "_consumer", "messages")

    def __init__(
        self, consumer: Consumer, c: t.Batch, messages: tuple[IncomingMessage, ...]
    ) -> None:
        self._consumer = consumer
        self._c = c
        self.messages = messages

    @property
    def first_sequence(self) -> int:
        return self.messages[0].sequence

    @property
    def last_sequence(self) -> int:
        return self.messages[-1].sequence

    def __len__(self) -> int:
        return len(self.messages)

    def __iter__(self) -> Iterator[IncomingMessage]:
        return iter(self.messages)

    def __repr__(self) -> str:
        return f"Batch({self.first_sequence}..{self.last_sequence}, {len(self)} messages)"

    def ack(self) -> None:
        """Acknowledge every message of the batch, and every earlier one.

        Quiet when the connection is lost (the messages come again after the reconnect) or the
        subscription is closed. Raises SubscriptionEndedError when the server ended it.
        """
        self._consumer.ack(self._c, None)

    def ack_to(self, sequence: int) -> None:
        """Acknowledge up to sequence, which must be inside the batch, and every earlier one."""
        if isinstance(sequence, bool) or not isinstance(sequence, int):
            raise TypeError(f"sequence must be an int, not {type(sequence).__name__}")

        if not self.first_sequence <= sequence <= self.last_sequence:
            raise ValueError(
                f"sequence {sequence} is outside the batch "
                f"({self.first_sequence} to {self.last_sequence})"
            )

        self._consumer.ack(self._c, sequence)


class Subscription:
    """A named subscription to a topic, on a connection of its own: ``client.subscribe(...)``.

    The server keeps, per subscription name, how far its messages were acknowledged. A second
    subscription of the same name stands by, and gets messages once the first is gone.

    Use it from one thread at a time. When its connection is lost, librr_client reconnects during
    the next poll, at the node that served last, then the client's other nodes, and resumes after
    the last acknowledgment: messages that were not acknowledged come again. Closing it keeps the
    name and its place on the server.
    """

    __slots__ = ("__weakref__", "_consumer")

    def __init__(self, consumer: Consumer) -> None:
        self._consumer = consumer

    def __enter__(self) -> Subscription:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __iter__(self) -> Iterator[Batch]:
        """Each batch as take() returns it, until the subscription is closed."""
        while not self._consumer.closed:
            batch = self._consumer.take(stop_when_closed=True)

            if batch is None:
                return

            yield batch

    def __repr__(self) -> str:
        state = ", closed" if self._consumer.closed else ""
        return f"Subscription({self.topic!r}, {self.name!r}{state})"

    @property
    def topic(self) -> str:
        return self._consumer.topic

    @property
    def name(self) -> str:
        return self._consumer.name

    @property
    def closed(self) -> bool:
        return self._consumer.closed

    @property
    def peer(self) -> NodeAddress:
        """The node of the last connection: the one it followed a redirect to, if any."""
        return self._consumer.peer()

    @property
    def reconnects(self) -> int:
        """How many times librr_client reconnected the subscription."""
        return self._consumer.reconnects()

    def poll(self, timeout: float | timedelta) -> Batch | None:
        """The next batch, or None when none came within timeout (seconds or a timedelta; 0 does
        not wait).

        No batch comes when the topic has no new message, another subscription of the name is
        the active one, or the delivery window is full of messages not acknowledged. While the
        connection is lost, or the server answers that it cannot serve now (BUSY, NO_LEADER,
        STOPPING), it waits and tries again within the timeout; when the time ends first it raises
        that error (retryable), and the subscription stays usable. SubscriptionEndedError: the
        server ended the subscription for good, or it is closed.
        """
        return self._consumer.poll(timeout)

    def take(self) -> Batch:
        """The next batch: waits as long as it takes, through a lost connection too."""
        batch = self._consumer.take(stop_when_closed=False)
        assert batch is not None
        return batch

    def ping(self) -> None:
        """Keep the connection while working on a batch for longer than the server's keepalive.
        poll() and take() keep it otherwise. Quiet when the connection is lost: the next poll
        reconnects."""
        self._consumer.ping()

    def close(self) -> None:
        """Close the connection. The server keeps the name and its place. Safe to call twice."""
        self._consumer.close()
