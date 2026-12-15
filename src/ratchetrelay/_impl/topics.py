"""client.admin.topics over rrc_topic_create, rrc_topic_list, rrc_topic_alter and rrc_topic_drop."""

from __future__ import annotations

import builtins
import ctypes
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from .._native import types as t
from ..admin import (
    DeleteImpact,
    ExtensionChange,
    ExtensionImpact,
    Retention,
    SampledMessage,
    TopicChange,
    TopicInfo,
    TopicOptions,
    TopicSetting,
    UpdateImpact,
    topic_name,
    topic_pattern,
)
from ..errors import CreatedButNotReadError
from ..messaging import MessageId

if TYPE_CHECKING:
    from .._native.library import SampleCopy
    from ..client import Client, NodeAddress

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_UINT32_MAX = 0xFFFF_FFFF


def _text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


def topic_info(c: t.TopicInfo) -> TopicInfo:
    count = min(int(c.extension_count), t.RRC_EXTS_MAX)
    return TopicInfo(
        name=_text(c.name),
        id=int(c.topic_id),
        group=_text(c.group),
        partitions=int(c.partitions),
        max_message_bytes=int(c.max_message_bytes),
        segment_bytes=int(c.segment_bytes),
        retention=Retention._of_info(int(c.retention_ms)),
        message_count=int(c.messages),
        encrypted=bool(c.encrypted),
        settings_version=int(c.settings_version),
        extension_version=int(c.ext_version),
        extensions=tuple(_text(c.extensions[i].value) for i in range(count)),
    )


def c_options(options: TopicOptions) -> t.TopicOptions:
    """The C options. The struct keeps the arrays and strings it points to alive."""
    c = t.TopicOptions()
    c.partitions = options.partitions or 0
    c.max_message_bytes = options.max_message_bytes or 0
    c.segment_bytes = options.segment_bytes or 0
    retention = options.retention
    assert retention is None or isinstance(retention, Retention)

    if retention is None or retention.is_server_default:
        c.retention_ms = t.RRC_RETENTION_DEFAULT
    elif retention.is_forever:
        c.retention_ms = t.RRC_RETENTION_FOREVER
    else:
        c.retention_ms = retention._millis()

    c.encryption = options.encryption.value

    if options.extensions:
        names = [n.encode("utf-8") for n in options.extensions]
        c.extensions = (ctypes.c_char_p * len(names))(*names)
        c.extension_count = len(names)

    if options.new_group is not None:
        c.group = options.new_group.encode("utf-8")
        c.create_group = 1
    elif options.group is not None:
        c.group = options.group.encode("utf-8")

    return c


def c_change(change: TopicChange) -> t.TopicChange:
    c = t.TopicChange(expected_version=change.topic.settings_version)
    retention = change.retention
    assert retention is None or isinstance(retention, Retention)

    if retention is not None:
        c.mask |= t.RRC_ALTER_RETENTION
        # In a change, 0 keeps for ever.
        c.retention_ms = 0 if retention.is_forever else retention._millis()

    if change.max_message_bytes is not None:
        c.mask |= t.RRC_ALTER_MAX_MESSAGE
        c.max_message_bytes = change.max_message_bytes

    if change.segment_bytes is not None:
        c.mask |= t.RRC_ALTER_SEGMENT
        c.segment_bytes = change.segment_bytes

    return c


def c_ext_change(change: ExtensionChange) -> t.TopicExtChange:
    """The C change. The struct keeps the name arrays it points to alive."""
    c = t.TopicExtChange(expected_version=change.topic.extension_version)

    if change.enable:
        names = [n.encode("utf-8") for n in change.enable]
        c.enable = (ctypes.c_char_p * len(names))(*names)
        c.enable_count = len(names)

    if change.disable:
        names = [n.encode("utf-8") for n in change.disable]
        c.disable = (ctypes.c_char_p * len(names))(*names)
        c.disable_count = len(names)

    return c


def sampled_message(copy: SampleCopy) -> SampledMessage:
    return SampledMessage(
        sequence=copy.sequence,
        commit_time=_EPOCH + timedelta(microseconds=copy.commit_time_us),
        message_id=MessageId.from_bytes(copy.message_id),
        schema_version=copy.payload_tag,
        value=copy.value,
        value_size=copy.value_size,
    )


def update_impact(c: t.TopicAlterInfo) -> UpdateImpact:
    return UpdateImpact(
        topic_id=int(c.topic_id),
        settings_version=int(c.settings_version),
        changed=TopicSetting._of_bits(int(c.changed)),
        reductions=TopicSetting._of_bits(int(c.reductions)),
        old_retention=Retention._of_info(int(c.old_retention_ms)),
        new_retention=Retention._of_info(int(c.new_retention_ms)),
        old_max_message_bytes=int(c.old_max_message_bytes),
        new_max_message_bytes=int(c.new_max_message_bytes),
        old_segment_bytes=int(c.old_segment_bytes),
        new_segment_bytes=int(c.new_segment_bytes),
        removed_files=int(c.detach_files),
        removed_bytes=int(c.detach_bytes),
        removed_messages=int(c.detach_messages),
        measured=not c.not_hosted,
    )


def delete_impact(c: t.TopicDropInfo) -> DeleteImpact:
    group = _text(c.group)
    return DeleteImpact(
        topic_id=int(c.topic_id),
        partitions=int(c.partitions),
        messages=int(c.messages),
        bytes=int(c.bytes),
        acl_rules=int(c.acl_rules),
        consumers=int(c.consumers),
        cursors=int(c.cursors),
        staged_transactions=int(c.staged_txns),
        prepared_transactions=int(c.prepared_txns),
        dropped_group=group or None,
        group_bytes=int(c.group_bytes),
        measured=not c.not_hosted,
    )


class TopicsImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    def create(self, name: str, options: TopicOptions | None = None) -> TopicInfo:
        raw = topic_name(name)

        if options is None:
            options = TopicOptions()
        elif not isinstance(options, TopicOptions):
            raise TypeError(f"options must be TopicOptions, not {type(options).__name__}")

        c = c_options(options)
        native = self._client._native

        def create(conn: int) -> tuple[int, int]:
            rc, created = native.topic_create(conn, raw, c)
            return rc, int(created.topic_id)

        topic_id = self._client._request(create, f"create topic {name}")
        found = self._find(raw, f"read topic {name} after its create")

        if found is None:
            raise CreatedButNotReadError(
                f"topic {name} was created with id {topic_id}, but was gone before it could be "
                "read",
                topic_name=name,
                topic_id=topic_id,
            )

        return found

    def get(self, name: str) -> TopicInfo | None:
        return self._find(topic_name(name), f"get topic {name}")

    def list(
        self, pattern: str | None = None, *, node: str | NodeAddress | None = None
    ) -> builtins.list[TopicInfo]:
        raw = topic_pattern(pattern)
        native = self._client._native

        def read(conn: int) -> tuple[int, builtins.list[TopicInfo]]:
            rc, topics = native.topic_list(conn, raw)
            return rc, [topic_info(c) for c in topics]

        what = "list topics" if pattern is None else f"list topics {pattern}"

        if node is None:
            return self._client._request(read, what)

        return self._client._request_on(node, read, what)

    def update(self, change: TopicChange) -> UpdateImpact:
        return self._alter(change, dry_run=False)

    def preview_update(self, change: TopicChange) -> UpdateImpact:
        return self._alter(change, dry_run=True)

    def delete(self, name: str) -> DeleteImpact:
        return self._drop(name, dry_run=False)

    def preview_delete(self, name: str) -> DeleteImpact:
        return self._drop(name, dry_run=True)

    def change_extensions(self, change: ExtensionChange) -> ExtensionImpact:
        return self._ext(change, dry_run=False)

    def preview_extensions(self, change: ExtensionChange) -> ExtensionImpact:
        return self._ext(change, dry_run=True)

    def sample(self, name: str, *, budget_bytes: int | None = None) -> SampledMessage | None:
        raw = topic_name(name)

        if budget_bytes is not None:
            if isinstance(budget_bytes, bool) or not isinstance(budget_bytes, int):
                raise TypeError(f"budget_bytes must be an int, not {type(budget_bytes).__name__}")

            if not 1 <= budget_bytes <= _UINT32_MAX:
                raise ValueError(f"budget_bytes must be 1 to {_UINT32_MAX}, not {budget_bytes}")

        budget = budget_bytes or 0
        native = self._client._native

        def read(conn: int) -> tuple[int, SampledMessage | None]:
            rc, copy = native.sample(conn, raw, budget)
            return rc, None if copy is None else sampled_message(copy)

        return self._client._request(read, f"sample topic {name}")

    def _ext(self, change: ExtensionChange, *, dry_run: bool) -> ExtensionImpact:
        if not isinstance(change, ExtensionChange):
            raise TypeError(f"change must be an ExtensionChange, not {type(change).__name__}")

        raw = topic_name(change.topic.name)
        c = c_ext_change(change)
        native = self._client._native

        def ext(conn: int) -> tuple[int, ExtensionImpact]:
            rc, info = native.topic_ext(conn, raw, c, dry_run)
            return rc, ExtensionImpact(
                extension_version=int(info.ext_version),
                added=int(info.added),
                removed=int(info.removed),
                enabled=int(info.enabled),
            )

        verb = "preview the extension change of" if dry_run else "change the extensions of"
        return self._client._request(ext, f"{verb} topic {change.topic.name}")

    def _find(self, raw: bytes, what: str) -> TopicInfo | None:
        native = self._client._native

        def read(conn: int) -> tuple[int, TopicInfo | None]:
            rc, topics = native.topic_list(conn, raw)
            # The name has no '*', so the list holds at most this topic: keep only an exact match.
            exact = (topic_info(c) for c in topics if c.name == raw)
            return rc, next(exact, None)

        return self._client._request(read, what)

    def _alter(self, change: TopicChange, *, dry_run: bool) -> UpdateImpact:
        if not isinstance(change, TopicChange):
            raise TypeError(f"change must be a TopicChange, not {type(change).__name__}")

        raw = topic_name(change.topic.name)
        c = c_change(change)
        native = self._client._native

        def alter(conn: int) -> tuple[int, UpdateImpact]:
            rc, info = native.topic_alter(conn, raw, c, dry_run, change.confirm_reduction)
            return rc, update_impact(info)

        verb = "preview the update of" if dry_run else "update"
        return self._client._request(alter, f"{verb} topic {change.topic.name}")

    def _drop(self, name: str, *, dry_run: bool) -> DeleteImpact:
        raw = topic_name(name)
        native = self._client._native

        def drop(conn: int) -> tuple[int, DeleteImpact]:
            rc, info = native.topic_drop(conn, raw, dry_run)
            return rc, delete_impact(info)

        verb = "preview the delete of" if dry_run else "delete"
        return self._client._request(drop, f"{verb} topic {name}")
