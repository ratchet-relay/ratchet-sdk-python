"""Finding, loading and checking librr_client, and the typed calls the rest of the SDK makes."""

from __future__ import annotations

import ctypes
import ctypes.util
import os
import shutil
import subprocess
import sys
import threading
from dataclasses import dataclass
from typing import Any

from ..errors import LibraryError
from . import types as t

ENV_LIBRARY = "RATCHET_LIBRR_CLIENT"
PKG_CONFIG_MODULE = "librr_client"
# The librr_client version this SDK is written for. Its structs can change between minor versions
# during 0.x, so the minor version must match too.
SUPPORTED_VERSION = (0, 1)

_load_lock = threading.Lock()
_loaded: Native | None = None


def unpack_version(packed: int) -> tuple[int, int]:
    """The (major, minor) of a version packed as rrc_version packs it: major << 16 | minor."""
    return packed >> 16, packed & 0xFFFF


def is_supported(version: tuple[int, int]) -> bool:
    return version == SUPPORTED_VERSION


def _file_names() -> tuple[str, ...]:
    if sys.platform == "darwin":
        return ("librr_client.0.dylib", "librr_client.dylib")

    return ("librr_client.so.0", "librr_client.so")


def _pkg_config_libdir() -> str | None:
    tool = shutil.which("pkg-config")

    if tool is None:
        return None

    try:
        done = subprocess.run(
            [tool, "--variable=libdir", PKG_CONFIG_MODULE],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None

    libdir = done.stdout.strip()
    return libdir if done.returncode == 0 and libdir else None


def candidates() -> list[tuple[str, str]]:
    """Where to look for the library, in order: (how it was found, a path or a file name).

    The environment variable, when it is set, is the only place: a path given on purpose never falls
    back to another library.
    """
    explicit = os.environ.get(ENV_LIBRARY)

    if explicit:
        return [(ENV_LIBRARY, explicit)]

    found: list[tuple[str, str]] = []
    name = ctypes.util.find_library("rr_client")

    if name is not None:
        found.append(("system search", name))

    libdir = _pkg_config_libdir()

    if libdir is not None:
        found.extend(("pkg-config", os.path.join(libdir, f)) for f in _file_names())

    found.extend(("loader default", f) for f in _file_names())
    unique: dict[str, tuple[str, str]] = {}

    for source, path in found:
        unique.setdefault(path, (source, path))

    return list(unique.values())


def load() -> Native:
    """The loaded and checked library, loaded on the first call."""
    global _loaded

    with _load_lock:
        if _loaded is None:
            _loaded = _load_first()

        return _loaded


def _load_first() -> Native:
    tried: list[str] = []

    for how, where in candidates():
        try:
            cdll = ctypes.CDLL(where)
        except OSError as e:
            tried.append(f"{where} ({how}): {e}")
            continue

        path = getattr(cdll, "_name", where)

        try:
            return Native(cdll, path)
        except LibraryError as e:
            tried.append(f"{where} ({how}): {e}")

    detail = "\n  ".join(tried) if tried else "nothing to try"
    raise LibraryError(
        "cannot load librr_client "
        f"{SUPPORTED_VERSION[0]}.{SUPPORTED_VERSION[1]}. Install its dev package, or set "
        f"{ENV_LIBRARY} to the library file. Tried:\n  {detail}"
    )


@dataclass(frozen=True, slots=True)
class SampleCopy:
    """A sampled message, copied out of the library's buffer."""

    sequence: int
    commit_time_us: int
    payload_tag: int
    message_id: bytes
    value: bytes | None
    value_size: int


@dataclass(frozen=True, slots=True)
class MessageCopy:
    """A consumed message, copied out of the consumer's buffer."""

    sequence: int
    commit_time_us: int
    payload_tag: int
    message_id: bytes
    value: bytes
    redelivered: bool
    txn_first: bool
    txn_last: bool


@dataclass(frozen=True, slots=True)
class GroupCopy:
    """A data group and its member rows, copied out of the library's block. The copy's members
    pointer is not valid: the rows are in members."""

    group: t.Group
    members: list[t.Node]


def _text(raw: bytes | None) -> str:
    return "" if raw is None else raw.decode("utf-8", "replace")


class Native:
    """librr_client with the argument and result types of each function this SDK calls."""

    def __init__(self, cdll: ctypes.CDLL, path: str) -> None:
        self.path = path

        try:
            version_fn = cdll.rrc_version
        except AttributeError:
            raise LibraryError(
                "this librr_client is too old: it has no rrc_version, so its struct layouts "
                "cannot be checked"
            ) from None

        version_fn.argtypes = ()
        version_fn.restype = ctypes.c_uint32
        self.version = unpack_version(int(version_fn()))

        if not is_supported(self.version):
            raise LibraryError(
                f"librr_client {self.version[0]}.{self.version[1]} is not supported: this SDK "
                f"needs {SUPPORTED_VERSION[0]}.{SUPPORTED_VERSION[1]}"
            )

        c_conn = ctypes.c_void_p
        p_int = ctypes.POINTER(ctypes.c_int)

        def bind(name: str, args: tuple[Any, ...], result: Any) -> Any:
            fn = getattr(cdll, name)
            fn.argtypes = args
            fn.restype = result
            return fn

        self._connect_ex = bind(
            "rrc_connect_ex",
            (ctypes.POINTER(t.Options), ctypes.POINTER(c_conn), p_int),
            ctypes.c_int,
        )
        self._close = bind("rrc_close", (c_conn,), None)
        self._set_timeout = bind("rrc_set_timeout", (c_conn, ctypes.c_uint32), ctypes.c_int)
        self._server_info = bind("rrc_server_info", (c_conn,), ctypes.POINTER(t.ServerInfo))
        self._last_server_error = bind("rrc_last_server_error", (c_conn,), ctypes.c_int)
        self._not_taken = bind("rrc_not_taken", (ctypes.c_int, ctypes.c_int), ctypes.c_int)
        self._peer_host = bind("rrc_peer_host", (c_conn,), ctypes.c_char_p)
        self._peer_port = bind("rrc_peer_port", (c_conn,), ctypes.c_uint16)
        self._strerror = bind("rrc_strerror", (ctypes.c_int,), ctypes.c_char_p)
        self._server_strerror = bind("rrc_server_strerror", (ctypes.c_int,), ctypes.c_char_p)
        self._last_rejection = bind("rrc_last_rejection", (c_conn,), ctypes.POINTER(t.Rejection))
        self._publish = bind(
            "rrc_publish",
            (
                c_conn,
                ctypes.c_char_p,
                ctypes.c_char_p,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_void_p,
                ctypes.c_size_t,
                ctypes.c_void_p,
                ctypes.c_size_t,
                p_int,
            ),
            ctypes.c_int,
        )

        self._topic_create = bind(
            "rrc_topic_create",
            (
                c_conn,
                ctypes.c_char_p,
                ctypes.POINTER(t.TopicOptions),
                ctypes.POINTER(t.TopicCreated),
            ),
            ctypes.c_int,
        )
        self._topic_list = bind(
            "rrc_topic_list",
            (
                c_conn,
                ctypes.c_char_p,
                ctypes.POINTER(ctypes.POINTER(t.TopicInfo)),
                ctypes.POINTER(ctypes.c_size_t),
            ),
            ctypes.c_int,
        )
        self._topic_free = bind("rrc_topic_free", (ctypes.POINTER(t.TopicInfo),), None)
        self._topic_drop = bind(
            "rrc_topic_drop",
            (c_conn, ctypes.c_char_p, ctypes.c_int, ctypes.POINTER(t.TopicDropInfo)),
            ctypes.c_int,
        )
        self._topic_alter = bind(
            "rrc_topic_alter",
            (
                c_conn,
                ctypes.c_char_p,
                ctypes.POINTER(t.TopicChange),
                ctypes.c_int,
                ctypes.c_int,
                ctypes.POINTER(t.TopicAlterInfo),
            ),
            ctypes.c_int,
        )
        self._bind_admin(bind, c_conn)
        self._bind_consumer(bind)
        self._bind_cluster(bind, c_conn)

    def _bind_admin(self, bind: Any, c_conn: Any) -> None:
        """The ACL, extension change and sample calls."""
        self._topic_ext = bind(
            "rrc_topic_ext",
            (
                c_conn,
                ctypes.c_char_p,
                ctypes.POINTER(t.TopicExtChange),
                ctypes.c_int,
                ctypes.POINTER(t.TopicExtInfo),
            ),
            ctypes.c_int,
        )
        self._acl_list = bind(
            "rrc_acl_list",
            (
                c_conn,
                ctypes.c_char_p,
                ctypes.POINTER(ctypes.POINTER(t.AclRule)),
                ctypes.POINTER(ctypes.c_size_t),
                ctypes.POINTER(ctypes.c_uint64),
            ),
            ctypes.c_int,
        )
        self._acl_free = bind("rrc_acl_free", (ctypes.POINTER(t.AclRule),), None)
        self._acl_change = bind(
            "rrc_acl_change",
            (
                c_conn,
                ctypes.c_uint64,
                ctypes.POINTER(t.AclRow),
                ctypes.c_size_t,
                ctypes.POINTER(t.AclChanged),
            ),
            ctypes.c_int,
        )
        self._sample = bind(
            "rrc_sample",
            (c_conn, ctypes.c_char_p, ctypes.c_uint32, ctypes.POINTER(t.Sample)),
            ctypes.c_int,
        )
        self._sample_free = bind("rrc_sample_free", (ctypes.POINTER(t.Sample),), None)

    def _bind_cluster(self, bind: Any, c_conn: Any) -> None:
        """The cluster calls."""
        self._health = bind(
            "rrc_health",
            (c_conn, ctypes.POINTER(ctypes.c_int), ctypes.POINTER(ctypes.c_uint32)),
            ctypes.c_int,
        )
        self._node_list = bind(
            "rrc_node_list",
            (c_conn, ctypes.POINTER(ctypes.POINTER(t.Node)), ctypes.POINTER(ctypes.c_size_t)),
            ctypes.c_int,
        )
        self._node_free = bind("rrc_node_free", (ctypes.POINTER(t.Node),), None)
        self._group_list = bind(
            "rrc_group_list",
            (c_conn, ctypes.POINTER(ctypes.POINTER(t.Group)), ctypes.POINTER(ctypes.c_size_t)),
            ctypes.c_int,
        )
        self._group_free = bind("rrc_group_free", (ctypes.POINTER(t.Group),), None)
        self._cluster_settings = bind(
            "rrc_cluster_settings", (c_conn, ctypes.POINTER(t.ClusterSettings)), ctypes.c_int
        )
        self._cluster_settings_default = bind(
            "rrc_cluster_settings_default", (ctypes.POINTER(t.ClusterSettings),), None
        )

    def _bind_consumer(self, bind: Any) -> None:
        """The consumer calls."""
        c_consumer = ctypes.c_void_p
        p_batch = ctypes.POINTER(t.Batch)
        self._consumer_open = bind(
            "rrc_consumer_open",
            (
                ctypes.POINTER(t.Options),
                ctypes.c_char_p,
                ctypes.c_char_p,
                ctypes.POINTER(t.ConsumerOptions),
                ctypes.POINTER(c_consumer),
                ctypes.POINTER(ctypes.c_int),
            ),
            ctypes.c_int,
        )
        self._consumer_close = bind("rrc_consumer_close", (c_consumer,), None)
        self._consumer_next = bind(
            "rrc_consumer_next", (c_consumer, ctypes.c_uint32, p_batch), ctypes.c_int
        )
        self._consumer_ack = bind("rrc_consumer_ack", (c_consumer, p_batch), ctypes.c_int)
        self._consumer_ack_to = bind(
            "rrc_consumer_ack_to", (c_consumer, p_batch, ctypes.c_uint64), ctypes.c_int
        )
        self._consumer_seek = bind(
            "rrc_consumer_seek",
            (c_consumer, ctypes.c_uint8, ctypes.c_uint64, ctypes.POINTER(ctypes.c_uint64)),
            ctypes.c_int,
        )
        self._consumer_ping = bind("rrc_consumer_ping", (c_consumer,), ctypes.c_int)
        self._consumer_reconnects = bind("rrc_consumer_reconnects", (c_consumer,), ctypes.c_int)
        self._consumer_server_error = bind("rrc_consumer_server_error", (c_consumer,), ctypes.c_int)
        self._consumer_peer_host = bind("rrc_consumer_peer_host", (c_consumer,), ctypes.c_char_p)
        self._consumer_peer_port = bind("rrc_consumer_peer_port", (c_consumer,), ctypes.c_uint16)

    def connect(self, options: t.Options) -> tuple[int, int, int | None]:
        """(status, server error, connection handle or None)."""
        conn = ctypes.c_void_p()
        server_error = ctypes.c_int(t.RRC_SRV_NONE)
        rc = int(self._connect_ex(ctypes.byref(options), ctypes.byref(conn), server_error))
        return rc, int(server_error.value), conn.value

    def close(self, conn: int) -> None:
        self._close(conn)

    def set_timeout(self, conn: int, timeout_ms: int) -> int:
        return int(self._set_timeout(conn, timeout_ms))

    def server_info(self, conn: int) -> t.ServerInfo:
        info: t.ServerInfo = self._server_info(conn).contents
        return t.ServerInfo.from_buffer_copy(info)

    def last_server_error(self, conn: int) -> int:
        return int(self._last_server_error(conn))

    def not_taken(self, status: int, server_error: int) -> bool:
        return bool(self._not_taken(status, server_error))

    def peer(self, conn: int) -> tuple[str, int]:
        return _text(self._peer_host(conn)), int(self._peer_port(conn))

    def strerror(self, status: int) -> str:
        return _text(self._strerror(status))

    def server_strerror(self, code: int) -> str:
        return _text(self._server_strerror(code))

    def last_rejection(self, conn: int) -> tuple[int, str, str]:
        r: t.Rejection = self._last_rejection(conn).contents
        return int(r.code), _text(r.ext), _text(r.text)

    def publish(self, conn: int, topic: bytes, message_id: bytes, value: bytes) -> tuple[int, int]:
        """(status, RRC_PUBLISH_* result). An empty value is sent as NULL with length 0, and no
        headers as NULL with count 0."""
        result = ctypes.c_int(t.RRC_PUBLISH_OK)
        rc = int(
            self._publish(
                conn,
                topic,
                message_id,
                None,
                0,
                value if value else None,
                len(value),
                None,
                0,
                ctypes.byref(result),
            )
        )
        return rc, int(result.value)

    def topic_create(
        self, conn: int, name: bytes, options: t.TopicOptions
    ) -> tuple[int, t.TopicCreated]:
        """(status, the id and log index of the new topic)."""
        created = t.TopicCreated()
        rc = int(self._topic_create(conn, name, ctypes.byref(options), ctypes.byref(created)))
        return rc, created

    def topic_list(self, conn: int, pattern: bytes) -> tuple[int, list[t.TopicInfo]]:
        """(status, a copy of each topic). The library's array is freed before this returns."""
        topics = ctypes.POINTER(t.TopicInfo)()
        count = ctypes.c_size_t(0)
        rc = int(self._topic_list(conn, pattern, ctypes.byref(topics), ctypes.byref(count)))

        try:
            if rc != t.RRC_OK or not topics:
                return rc, []

            return rc, [t.TopicInfo.from_buffer_copy(topics[i]) for i in range(count.value)]
        finally:
            self._topic_free(topics)

    def topic_drop(self, conn: int, name: bytes, dry_run: bool) -> tuple[int, t.TopicDropInfo]:
        info = t.TopicDropInfo()
        rc = int(self._topic_drop(conn, name, int(dry_run), ctypes.byref(info)))
        return rc, info

    def topic_alter(
        self,
        conn: int,
        name: bytes,
        change: t.TopicChange,
        dry_run: bool,
        confirm_reduction: bool,
    ) -> tuple[int, t.TopicAlterInfo]:
        info = t.TopicAlterInfo()
        rc = int(
            self._topic_alter(
                conn,
                name,
                ctypes.byref(change),
                int(dry_run),
                int(confirm_reduction),
                ctypes.byref(info),
            )
        )
        return rc, info

    def topic_ext(
        self, conn: int, name: bytes, change: t.TopicExtChange, dry_run: bool
    ) -> tuple[int, t.TopicExtInfo]:
        info = t.TopicExtInfo()
        rc = int(
            self._topic_ext(conn, name, ctypes.byref(change), int(dry_run), ctypes.byref(info))
        )
        return rc, info

    def acl_list(
        self, conn: int, principal: bytes | None
    ) -> tuple[int, list[tuple[bytes, bytes, int]], int]:
        """(status, each rule as (principal, topic, actions), the table version). The library's
        array is freed before this returns."""
        rules = ctypes.POINTER(t.AclRule)()
        count = ctypes.c_size_t(0)
        version = ctypes.c_uint64(0)
        rc = int(
            self._acl_list(
                conn, principal, ctypes.byref(rules), ctypes.byref(count), ctypes.byref(version)
            )
        )

        try:
            if rc != t.RRC_OK or not rules:
                return rc, [], int(version.value)

            copied = [
                (bytes(rules[i].principal), bytes(rules[i].topic), int(rules[i].actions))
                for i in range(count.value)
            ]
            return rc, copied, int(version.value)
        finally:
            self._acl_free(rules)

    def acl_change(
        self, conn: int, expected_version: int, rows: ctypes.Array[t.AclRow]
    ) -> tuple[int, int]:
        """(status, the table version after the change)."""
        changed = t.AclChanged()
        rc = int(self._acl_change(conn, expected_version, rows, len(rows), ctypes.byref(changed)))
        return rc, int(changed.version)

    def sample(self, conn: int, topic: bytes, budget: int) -> tuple[int, SampleCopy | None]:
        """(status, the sampled message copied out, or None when the topic has none). The
        library's buffers are freed before this returns."""
        out = t.Sample()
        rc = int(self._sample(conn, topic, budget, ctypes.byref(out)))

        try:
            if rc != t.RRC_OK or not out.found:
                return rc, None

            value: bytes | None = None

            if not out.value_omitted:
                # An empty value is NULL with length 0.
                value = ctypes.string_at(out.value, out.value_len) if out.value_len else b""

            return rc, SampleCopy(
                sequence=int(out.sequence),
                commit_time_us=int(out.commit_time_us),
                payload_tag=int(out.payload_tag),
                message_id=bytes(out.message_id),
                value=value,
                value_size=int(out.value_size),
            )
        finally:
            self._sample_free(ctypes.byref(out))

    def health(self, conn: int) -> tuple[int, int, int]:
        """(status, state, reason bits) of the node of this connection."""
        state = ctypes.c_int(0)
        reasons = ctypes.c_uint32(0)
        rc = int(self._health(conn, ctypes.byref(state), ctypes.byref(reasons)))
        return rc, int(state.value), int(reasons.value)

    def node_list(self, conn: int) -> tuple[int, list[t.Node]]:
        """(status, a copy of each node row). The library's array is freed before this returns."""
        nodes = ctypes.POINTER(t.Node)()
        count = ctypes.c_size_t(0)
        rc = int(self._node_list(conn, ctypes.byref(nodes), ctypes.byref(count)))

        try:
            if rc != t.RRC_OK or not nodes:
                return rc, []

            return rc, [t.Node.from_buffer_copy(nodes[i]) for i in range(count.value)]
        finally:
            self._node_free(nodes)

    def group_list(self, conn: int) -> tuple[int, list[GroupCopy]]:
        """(status, a copy of each group with its members). The library's block is freed before
        this returns."""
        groups = ctypes.POINTER(t.Group)()
        count = ctypes.c_size_t(0)
        rc = int(self._group_list(conn, ctypes.byref(groups), ctypes.byref(count)))

        try:
            if rc != t.RRC_OK or not groups:
                return rc, []

            copies = []

            for i in range(count.value):
                group = groups[i]
                members = group.members
                rows = [t.Node.from_buffer_copy(members[j]) for j in range(group.member_count)]
                copy = t.Group.from_buffer_copy(group)
                copy.members = None
                copies.append(GroupCopy(copy, rows))

            return rc, copies
        finally:
            self._group_free(groups)

    def cluster_settings(self, conn: int) -> tuple[int, t.ClusterSettings]:
        settings = t.ClusterSettings()
        rc = int(self._cluster_settings(conn, ctypes.byref(settings)))
        return rc, settings

    def cluster_settings_default(self) -> t.ClusterSettings:
        settings = t.ClusterSettings()
        self._cluster_settings_default(ctypes.byref(settings))
        return settings

    def consumer_open(
        self, options: t.Options, topic: bytes, name: bytes, copts: t.ConsumerOptions
    ) -> tuple[int, int, int | None]:
        """(status, server error, consumer handle or None)."""
        consumer = ctypes.c_void_p()
        server_error = ctypes.c_int(t.RRC_SRV_NONE)
        rc = int(
            self._consumer_open(
                ctypes.byref(options),
                topic,
                name,
                ctypes.byref(copts),
                ctypes.byref(consumer),
                ctypes.byref(server_error),
            )
        )
        return rc, int(server_error.value), consumer.value

    def consumer_close(self, consumer: int) -> None:
        self._consumer_close(consumer)

    def consumer_next(
        self, consumer: int, timeout_ms: int
    ) -> tuple[int, t.Batch, list[MessageCopy]]:
        """(status, the batch struct, a copy of each message). The struct's message pointer is
        valid only until the next consumer call; acknowledging needs only the rest of it."""
        batch = t.Batch()
        rc = int(self._consumer_next(consumer, timeout_ms, ctypes.byref(batch)))

        if rc != t.RRC_OK or not batch.messages:
            return rc, batch, []

        copies = []

        for i in range(batch.count):
            m = batch.messages[i]
            # An empty value is NULL with length 0.
            value = ctypes.string_at(m.value, m.value_len) if m.value_len else b""
            copies.append(
                MessageCopy(
                    sequence=int(m.sequence),
                    commit_time_us=int(m.commit_time_us),
                    payload_tag=int(m.payload_tag),
                    message_id=bytes(m.message_id),
                    value=value,
                    redelivered=bool(m.redelivered),
                    txn_first=bool(m.txn_first),
                    txn_last=bool(m.txn_last),
                )
            )

        return rc, batch, copies

    def consumer_ack(self, consumer: int, batch: t.Batch, sequence: int | None) -> int:
        """Acknowledge the whole batch, or up to sequence inside it."""
        if sequence is None:
            return int(self._consumer_ack(consumer, ctypes.byref(batch)))

        return int(self._consumer_ack_to(consumer, ctypes.byref(batch), sequence))

    def consumer_seek(self, consumer: int, kind: int, value: int) -> tuple[int, int]:
        """(status, the sequence the consumer now stands after)."""
        cursor = ctypes.c_uint64()
        rc = int(self._consumer_seek(consumer, kind, value, ctypes.byref(cursor)))
        return rc, int(cursor.value)

    def consumer_ping(self, consumer: int) -> int:
        return int(self._consumer_ping(consumer))

    def consumer_reconnects(self, consumer: int) -> int:
        return int(self._consumer_reconnects(consumer))

    def consumer_server_error(self, consumer: int) -> int:
        return int(self._consumer_server_error(consumer))

    def consumer_peer(self, consumer: int) -> tuple[str, int]:
        return _text(self._consumer_peer_host(consumer)), int(self._consumer_peer_port(consumer))
