"""Messages and their ids."""

from __future__ import annotations

import builtins
import enum
import hashlib
import uuid
from dataclasses import dataclass
from typing import Any, NoReturn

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
class Message:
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
