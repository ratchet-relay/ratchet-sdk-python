"""Managing topics and ACLs: the services of ``client.admin`` and their values."""

from __future__ import annotations

import builtins
import enum
from collections.abc import Sequence
from dataclasses import KW_ONLY, dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Protocol

from ._native import types as t
from .messaging import MessageId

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


def acl_pattern(pattern: object, what: str, max_bytes: int) -> bytes:
    """The bytes of an ACL principal or topic pattern: a value, or a prefix that ends in '*'."""
    raw = _text(pattern, what, max_bytes)

    if b"*" in raw[:-1]:
        raise ValueError(f"'*' may only end {what}: {pattern!r}")

    return raw


def _names(value: Sequence[str], what: str) -> tuple[str, ...]:
    """Extension names: a sequence of 1 to 63-byte names, at most RRC_EXTS_MAX of them."""
    if isinstance(value, (str, bytes)):
        raise TypeError(f"{what} is a sequence of names, not one string")

    names = tuple(value)

    if len(names) > t.RRC_EXTS_MAX:
        raise ValueError(f"{what}: at most {t.RRC_EXTS_MAX} extensions, not {len(names)}")

    for name in names:
        _text(name, "an extension name", t.RRC_EXT_NAME_MAX)

    return names


def _count(value: object, what: str, high: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int, not {type(value).__name__}")

    if not 1 <= value <= high:
        raise ValueError(f"{what} must be 1 to {high}, not {value}")


def _version(value: object, what: str) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int, not {type(value).__name__}")

    if not 0 <= value <= _UINT64_MAX:
        raise ValueError(f"{what} must be 0 to {_UINT64_MAX}, not {value}")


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

        object.__setattr__(self, "extensions", _names(self.extensions, "extensions"))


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


@dataclass(frozen=True, slots=True)
class ExtensionChange:
    """Extensions to enable and disable on a topic, based on the extension version of ``topic``.

    At least one name in all, none in both lists, at most 8 in each. A node that has not loaded an
    extension fails the change with ServerError EXT_MISSING.
    """

    topic: TopicInfo
    _: KW_ONLY
    enable: Sequence[str] = ()
    disable: Sequence[str] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.topic, TopicInfo):
            raise TypeError(f"topic is a TopicInfo, not {type(self.topic).__name__}")

        enable = _names(self.enable, "enable")
        disable = _names(self.disable, "disable")

        if not enable and not disable:
            raise ValueError("a change enables or disables at least one extension")

        both = set(enable) & set(disable)

        if both:
            raise ValueError(f"enabled and disabled at once: {', '.join(sorted(both))}")

        object.__setattr__(self, "enable", enable)
        object.__setattr__(self, "disable", disable)


@dataclass(frozen=True, slots=True, kw_only=True)
class ExtensionImpact:
    """What a change of extensions did, or would do (a preview): the extension version after it,
    how many extensions it added and removed, and how many are enabled after it."""

    extension_version: int
    added: int
    removed: int
    enabled: int


@dataclass(frozen=True, slots=True, kw_only=True)
class SampledMessage:
    """One committed message of a topic, read to preview it.

    ``value`` is None when the message is above the budget of the sample; ``value_size`` is its
    real size either way. ``schema_version`` is 0 when the message has none.
    """

    sequence: int
    commit_time: datetime
    message_id: MessageId
    schema_version: int
    value: bytes | None
    value_size: int


class AclAction(enum.Flag):
    """What an ACL rule allows on the topics it covers."""

    PUBLISH = t.RRC_ACL_PUBLISH
    CONSUME = t.RRC_ACL_CONSUME
    ADMIN = t.RRC_ACL_ADMIN
    MONITOR = t.RRC_ACL_MONITOR

    @classmethod
    def _of_bits(cls, bits: int) -> AclAction:
        """The actions of a rule as the server sends them. A bit this SDK does not know is left
        out."""
        known = 0

        for action in cls:
            known |= action.value

        return cls(bits & known)


@dataclass(frozen=True, slots=True)
class AclRule:
    """A rule: a principal pattern, a topic pattern, and the actions it allows. A pattern is a
    value, or a prefix that ends in '*'."""

    principal: str
    topic: str
    actions: AclAction

    def __post_init__(self) -> None:
        acl_pattern(self.principal, "a principal pattern", t.RRC_ACL_PRINCIPAL_MAX)
        acl_pattern(self.topic, "a topic pattern", t.RRC_ACL_TOPIC_MAX)

        if not isinstance(self.actions, AclAction):
            raise TypeError(f"actions is an AclAction, not {type(self.actions).__name__}")


@dataclass(frozen=True, slots=True)
class AclTable:
    """The rules a client may see, in table order, and the version of the table they come from."""

    version: int
    rules: tuple[AclRule, ...]

    def __post_init__(self) -> None:
        _version(self.version, "version")
        object.__setattr__(self, "rules", tuple(self.rules))

    def change(self) -> AclChange:
        """A change based on this version of the table."""
        return AclChange(self.version)


class AclChange:
    """A batch of rule changes, applied all or none, in order. Based on the table version it was
    made from: the server refuses it with StaleVersionError when the table changed since.

    Each method adds a row and returns the change, so calls chain. At most 64 rows.
    """

    __slots__ = ("_expected_version", "_rows")

    def __init__(self, expected_version: int) -> None:
        _version(expected_version, "expected_version")
        self._expected_version = expected_version
        self._rows: list[tuple[int, bytes, bytes, int]] = []

    @property
    def expected_version(self) -> int:
        return self._expected_version

    def grant(self, principal: str, topic: str, actions: AclAction) -> AclChange:
        """Add the actions to the rule of principal and topic; make the rule when it is new."""
        return self._add(t.RRC_ACL_ADD, principal, topic, actions)

    def revoke(self, principal: str, topic: str, actions: AclAction) -> AclChange:
        """Take the actions away from the rule, and delete the rule when none are left. A rule that
        does not exist fails the whole change with ServerError NOT_FOUND."""
        return self._add(t.RRC_ACL_REMOVE, principal, topic, actions)

    def remove_principal(self, principal: str) -> AclChange:
        """Delete every rule whose principal pattern is exactly this one."""
        self._check_room()
        raw = acl_pattern(principal, "a principal pattern", t.RRC_ACL_PRINCIPAL_MAX)
        self._rows.append((t.RRC_ACL_REMOVE_PRINCIPAL, raw, b"", 0))
        return self

    def _add(self, op: int, principal: str, topic: str, actions: AclAction) -> AclChange:
        self._check_room()
        raw_principal = acl_pattern(principal, "a principal pattern", t.RRC_ACL_PRINCIPAL_MAX)
        raw_topic = acl_pattern(topic, "a topic pattern", t.RRC_ACL_TOPIC_MAX)

        if not isinstance(actions, AclAction):
            raise TypeError(f"actions is an AclAction, not {type(actions).__name__}")

        if not actions:
            raise ValueError("a row names at least one action")

        self._rows.append((op, raw_principal, raw_topic, actions.value))
        return self

    def _check_room(self) -> None:
        if len(self._rows) >= t.RRC_ACL_BATCH_MAX:
            raise ValueError(f"an AclChange has at most {t.RRC_ACL_BATCH_MAX} rows")

    def __repr__(self) -> str:
        return f"AclChange(expected_version={self._expected_version}, rows={len(self._rows)})"


class Acls(Protocol):
    """Reading and changing the ACL rules."""

    def list(self, principal: str | None = None) -> AclTable:
        """The rules the client may see: with admin on '*' all of them, else the rules of its own
        principal and those of topics it administers. principal keeps only the rules whose
        principal pattern is exactly it."""
        ...

    def change(self, change: AclChange) -> int:
        """Apply the change, all rows or none, and return the new table version. A stale version
        raises StaleVersionError: list again and rebuild the change. Each node applies it a
        moment apart: right after a grant, a request can still be denied."""
        ...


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

    def change_extensions(self, change: ExtensionChange) -> ExtensionImpact:
        """Enable and disable extensions on a topic. A stale extension version raises
        StaleVersionError: read the topic again."""
        ...

    def preview_extensions(self, change: ExtensionChange) -> ExtensionImpact:
        """Check a change of extensions without making it."""
        ...

    def sample(self, name: str, *, budget_bytes: int | None = None) -> SampledMessage | None:
        """One committed message of the topic, which the server picks, or None when it holds none.
        It changes nothing: no cursor, no ack. Needs consume on the topic. budget_bytes bounds
        the value sent back (None for the server default): a larger value comes back as None."""
        ...


class Admin(Protocol):
    """The admin services of a client."""

    @property
    def topics(self) -> Topics: ...

    @property
    def acls(self) -> Acls: ...
