"""Managing topics: the services of ``client.admin`` and their values."""

from __future__ import annotations

import builtins
import enum
from collections.abc import Sequence
from dataclasses import KW_ONLY, dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Protocol

from ._native import types as t

if TYPE_CHECKING:
    from .client import NodeAddress

_UINT32_MAX = 0xFFFF_FFFF
_UINT64_MAX = 0xFFFF_FFFF_FFFF_FFFF
_ONE_MS = timedelta(milliseconds=1)


def _text(value: object, what: str, max_bytes: int) -> bytes:
    """The UTF-8 bytes of a name: 1 to max_bytes bytes, no NUL."""
    if not isinstance(value, str):
        raise TypeError(f"{what} must be a str, not {type(value).__name__}")

    raw = value.encode("utf-8")

    if not 0 < len(raw) <= max_bytes or b"\0" in raw:
        raise ValueError(f"{what} has 1 to {max_bytes} bytes and no NUL: {value!r}")

    return raw


def topic_name(name: object) -> bytes:
    """The bytes of a topic name. A '*' is refused: a name is never a pattern."""
    raw = _text(name, "a topic name", t.RRC_TOPIC_NAME_MAX)

    if b"*" in raw:
        raise ValueError(f"a topic name has no '*' (it is not a pattern): {name!r}")

    return raw


def topic_pattern(pattern: object) -> bytes:
    """The bytes of a list pattern: None for every topic, a name, or a prefix that ends in '*'."""
    if pattern is None:
        return b""

    raw = _text(pattern, "a topic pattern", t.RRC_ACL_TOPIC_MAX)

    if b"*" in raw[:-1]:
        raise ValueError(f"'*' may only end a topic pattern: {pattern!r}")

    return raw


def _count(value: object, what: str, high: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int, not {type(value).__name__}")

    if not 1 <= value <= high:
        raise ValueError(f"{what} must be 1 to {high}, not {value}")


def _flag(value: object, what: str) -> None:
    if not isinstance(value, bool):
        raise TypeError(f"{what} must be a bool, not {type(value).__name__}")


@dataclass(frozen=True, slots=True)
class Retention:
    """How long a topic keeps its messages: a period, for ever, or the server's default.

    Use ``Retention.of(period)``, ``Retention.forever()`` or ``Retention.server_default()``. The
    server keeps whole milliseconds: a period is cut to them, and must be at least 1 ms.
    """

    period: timedelta | None = None
    is_forever: bool = False

    def __post_init__(self) -> None:
        _flag(self.is_forever, "is_forever")

        if self.period is None:
            return

        if not isinstance(self.period, timedelta):
            raise TypeError(f"a retention period is a timedelta, not {type(self.period).__name__}")

        if self.is_forever:
            raise ValueError("a retention is a period or for ever, not both")

        if self.period < _ONE_MS:
            raise ValueError(f"a retention period is at least 1 ms, not {self.period}")

    @classmethod
    def of(cls, period: timedelta) -> Retention:
        return cls(period)

    @classmethod
    def forever(cls) -> Retention:
        return cls(None, True)

    @classmethod
    def server_default(cls) -> Retention:
        return cls()

    @property
    def is_server_default(self) -> bool:
        return self.period is None and not self.is_forever

    @classmethod
    def _of_value(cls, value: Retention | timedelta, what: str) -> Retention:
        if isinstance(value, timedelta):
            return cls.of(value)

        if not isinstance(value, Retention):
            raise TypeError(f"{what} is a Retention or a timedelta, not {type(value).__name__}")

        return value

    @classmethod
    def _of_info(cls, millis: int) -> Retention:
        """A topic's retention as the server reports it: 0 keeps for ever."""
        return cls.forever() if millis == 0 else cls.of(timedelta(milliseconds=millis))

    def _millis(self) -> int:
        assert self.period is not None
        return self.period // _ONE_MS


class Encryption(enum.Enum):
    """Whether a new topic's messages are encrypted at rest."""

    SERVER_DEFAULT = t.RRC_ENC_DEFAULT
    ON = t.RRC_ENC_ON
    OFF = t.RRC_ENC_OFF


class TopicSetting(enum.Enum):
    """A setting of a topic that an update can change."""

    RETENTION = t.RRC_ALTER_RETENTION
    MAX_MESSAGE_BYTES = t.RRC_ALTER_MAX_MESSAGE
    SEGMENT_BYTES = t.RRC_ALTER_SEGMENT

    @classmethod
    def _of_bits(cls, bits: int) -> frozenset[TopicSetting]:
        return frozenset(s for s in cls if bits & s.value)


@dataclass(frozen=True, slots=True, kw_only=True)
class TopicOptions:
    """The settings of a new topic. None takes the server's default ([topic_defaults]).

    ``group`` puts the topic in a data group that exists, ``new_group`` makes the group with the
    topic; neither puts it in the default group. The group cannot change later. ``extensions``
    are enabled with the topic: a node that lacks one fails the create.
    """

    partitions: int | None = None
    max_message_bytes: int | None = None
    segment_bytes: int | None = None
    retention: Retention | timedelta | None = None
    encryption: Encryption = Encryption.SERVER_DEFAULT
    group: str | None = None
    new_group: str | None = None
    extensions: Sequence[str] = ()

    def __post_init__(self) -> None:
        if self.partitions is not None:
            _count(self.partitions, "partitions", _UINT32_MAX)

        if self.max_message_bytes is not None:
            _count(self.max_message_bytes, "max_message_bytes", _UINT32_MAX)

        if self.segment_bytes is not None:
            _count(self.segment_bytes, "segment_bytes", _UINT64_MAX)

        if self.retention is not None:
            object.__setattr__(self, "retention", Retention._of_value(self.retention, "retention"))

        if not isinstance(self.encryption, Encryption):
            raise TypeError(f"encryption is an Encryption, not {type(self.encryption).__name__}")

        if self.group is not None and self.new_group is not None:
            raise ValueError("give group or new_group, not both")

        for what in ("group", "new_group"):
            value = getattr(self, what)

            if value is not None:
                _text(value, what, t.RRC_TOPIC_NAME_MAX)

        if isinstance(self.extensions, (str, bytes)):
            raise TypeError("extensions is a sequence of names, not one string")

        names = tuple(self.extensions)

        if len(names) > t.RRC_EXTS_MAX:
            raise ValueError(f"at most {t.RRC_EXTS_MAX} extensions, not {len(names)}")

        for name in names:
            _text(name, "an extension name", t.RRC_EXT_NAME_MAX)

        object.__setattr__(self, "extensions", names)


@dataclass(frozen=True, slots=True, kw_only=True)
class TopicInfo:
    """A topic: its settings, and a snapshot of how many messages it holds."""

    name: str
    id: int
    group: str
    partitions: int
    max_message_bytes: int
    segment_bytes: int
    retention: Retention
    message_count: int
    encrypted: bool
    settings_version: int
    extension_version: int
    extensions: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _text(self.name, "a topic name", t.RRC_TOPIC_NAME_MAX)

        if not isinstance(self.retention, Retention):
            raise TypeError(f"retention is a Retention, not {type(self.retention).__name__}")

        _count(self.settings_version, "settings_version", _UINT32_MAX)
        _count(self.extension_version, "extension_version", _UINT32_MAX)


@dataclass(frozen=True, slots=True)
class TopicChange:
    """A change of a topic's settings, based on the settings version of ``topic``.

    A change that takes something away (a shorter or finite retention, a lower message limit, a
    smaller segment size) needs ``confirm_reduction=True``. The retention may not be the server
    default here: give a period or ``Retention.forever()``.
    """

    topic: TopicInfo
    _: KW_ONLY
    retention: Retention | timedelta | None = None
    max_message_bytes: int | None = None
    segment_bytes: int | None = None
    confirm_reduction: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.topic, TopicInfo):
            raise TypeError(f"topic is a TopicInfo, not {type(self.topic).__name__}")

        if self.retention is not None:
            retention = Retention._of_value(self.retention, "retention")

            if retention.is_server_default:
                raise ValueError("a change sets a retention period or for ever")

            object.__setattr__(self, "retention", retention)

        if self.max_message_bytes is not None:
            _count(self.max_message_bytes, "max_message_bytes", _UINT32_MAX)

        if self.segment_bytes is not None:
            _count(self.segment_bytes, "segment_bytes", _UINT64_MAX)

        _flag(self.confirm_reduction, "confirm_reduction")

        if self.retention is None and self.max_message_bytes is None and self.segment_bytes is None:
            raise ValueError(
                "a change sets at least one of retention, max_message_bytes and segment_bytes"
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class UpdateImpact:
    """What an update did, or what it would do (a preview).

    ``changed`` holds the settings whose value differs, ``reductions`` those that take something
    away. When the retention is cut, ``removed_files``, ``removed_bytes`` and ``removed_messages``
    are what the next retention pass removes. ``measured`` is false when the node that answered does
    not run the topic's group: those three are then 0, not measured.
    """

    topic_id: int
    settings_version: int
    changed: frozenset[TopicSetting]
    reductions: frozenset[TopicSetting]
    old_retention: Retention
    new_retention: Retention
    old_max_message_bytes: int
    new_max_message_bytes: int
    old_segment_bytes: int
    new_segment_bytes: int
    removed_files: int
    removed_bytes: int
    removed_messages: int
    measured: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class DeleteImpact:
    """What a delete removed, or what it would remove (a preview), as counted just before.

    ``consumers`` counts the active consumers of the topic's whole group. A delete rolls back
    ``staged_transactions`` and aborts ``prepared_transactions``, and removes ``acl_rules`` (the
    rules whose topic pattern is exactly the name). ``dropped_group`` is the data group that goes
    with its last topic, else None. ``measured`` is false when the node that answered does not run
    the topic's group: the counts it cannot read are then 0, not measured.
    """

    topic_id: int
    partitions: int
    messages: int
    bytes: int
    acl_rules: int
    consumers: int
    cursors: int
    staged_transactions: int
    prepared_transactions: int
    dropped_group: str | None
    group_bytes: int
    measured: bool


class Topics(Protocol):
    """Creating, reading, changing and deleting topics. Each call needs admin on the topic, and
    list shows the topics the client may publish, consume or administer."""

    def create(self, name: str, options: TopicOptions | None = None) -> TopicInfo:
        """Create a topic and read it back (one more request). The create is never retried after
        it took effect: a topic gone before the read raises CreatedButNotReadError."""
        ...

    def get(self, name: str) -> TopicInfo | None:
        """The topic of that exact name, or None."""
        ...

    def list(
        self, pattern: str | None = None, *, node: str | NodeAddress | None = None
    ) -> builtins.list[TopicInfo]:
        """The topics whose name matches: None for all, a name, or a prefix that ends in '*'. In
        topic id order. With node, that node answers, on a connection of its own, with no
        failover."""
        ...

    def update(self, change: TopicChange) -> UpdateImpact:
        """Change a topic's settings. A stale settings version raises StaleVersionError: read
        the topic again. A reduction without confirm_reduction raises ServerError
        CONFIRM_REQUIRED."""
        ...

    def preview_update(self, change: TopicChange) -> UpdateImpact:
        """What update would do, without changing anything."""
        ...

    def delete(self, name: str) -> DeleteImpact:
        """Delete a topic and all its messages, for good. Open subscriptions of it end."""
        ...

    def preview_delete(self, name: str) -> DeleteImpact:
        """What delete would remove, without removing anything."""
        ...


class Admin(Protocol):
    """The admin services of a client."""

    @property
    def topics(self) -> Topics: ...
