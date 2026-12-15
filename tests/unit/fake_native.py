"""A fake librr_client for the unit tests."""

from __future__ import annotations

from dataclasses import dataclass, field

from ratchetrelay import ErrorCode
from ratchetrelay._native import library
from ratchetrelay._native import types as t

IDENTITY = "spiffe://example.org/node/*"
NOT_TAKEN = {ErrorCode.BUSY, ErrorCode.STOPPING, ErrorCode.NO_LEADER}


@dataclass
class FakeNative:
    """librr_client as the client sees it. A node answers each connect with the next entry of
    its refusals (the last one repeats; RRC_OK connects), or connects when it has none. Each
    publish answers the next entry of answers, or succeeds.

    The topic calls keep topics in a dict. Each answers the next entry of topic_answers, (status,
    server error), and does nothing when that is not RRC_OK. calls records each topic call."""

    refusals: dict[tuple[str, int], list[tuple[int, int]]] = field(default_factory=dict)
    answers: list[tuple[int, int, int]] = field(default_factory=list)
    connects: list[tuple[str, int]] = field(default_factory=list)
    closed: list[int] = field(default_factory=list)
    published: list[tuple[int, bytes, bytes, bytes]] = field(default_factory=list)
    timeouts: list[int] = field(default_factory=list)
    open: dict[int, tuple[str, int]] = field(default_factory=dict)
    last_error: dict[int, int] = field(default_factory=dict)
    version: tuple[int, int] = library.SUPPORTED_VERSION
    path: str = "fake"
    _next: int = 100
    topics: dict[bytes, t.TopicInfo] = field(default_factory=dict)
    topic_answers: list[tuple[int, int]] = field(default_factory=list)
    calls: list[tuple[str, int, bytes]] = field(default_factory=list)
    created: list[t.TopicOptions] = field(default_factory=list)
    altered: list[tuple[t.TopicChange, bool, bool]] = field(default_factory=list)
    dropped: list[bool] = field(default_factory=list)
    alter_info: t.TopicAlterInfo = field(default_factory=t.TopicAlterInfo)
    drop_info: t.TopicDropInfo = field(default_factory=t.TopicDropInfo)
    # Delete a topic right after its create, as another client could.
    vanish_on_create: bool = False

    def connect(self, options: t.Options) -> tuple[int, int, int | None]:
        node = (options.host.decode(), options.port)
        self.connects.append(node)
        queue = self.refusals.get(node)

        if queue:
            rc, server_error = queue.pop(0) if len(queue) > 1 else queue[0]

            if rc != t.RRC_OK:
                return rc, server_error, None

        self._next += 1
        self.open[self._next] = node
        return t.RRC_OK, t.RRC_SRV_NONE, self._next

    def close(self, conn: int) -> None:
        assert conn in self.open, "closed twice or never opened"
        del self.open[conn]
        self.closed.append(conn)

    def set_timeout(self, conn: int, timeout_ms: int) -> int:
        self.timeouts.append(timeout_ms)
        return t.RRC_OK

    def server_info(self, conn: int) -> t.ServerInfo:
        return t.ServerInfo(
            session_id=1,
            max_message_bytes=1000,
            max_frame_bytes=2000,
            txn_max_bytes=3000,
            txn_max_messages=4,
            txn_timeout_ms=5000,
        )

    def last_server_error(self, conn: int) -> int:
        return self.last_error.get(conn, t.RRC_SRV_NONE)

    def not_taken(self, status: int, server_error: int) -> bool:
        return status == t.RRC_ERR_SERVER and server_error in NOT_TAKEN

    def peer(self, conn: int) -> tuple[str, int]:
        return self.open[conn]

    def strerror(self, status: int) -> str:
        return f"status {status}"

    def server_strerror(self, code: int) -> str:
        return f"server code {code}"

    def last_rejection(self, conn: int) -> tuple[int, str, str]:
        return 3, "ext", "no"

    def publish(self, conn: int, topic: bytes, message_id: bytes, value: bytes) -> tuple[int, int]:
        assert conn in self.open
        self.published.append((conn, topic, message_id, value))
        rc, server_error, result = (
            self.answers.pop(0) if self.answers else (t.RRC_OK, 0, t.RRC_PUBLISH_OK)
        )
        self.last_error[conn] = server_error
        return rc, result

    def _topic_call(self, name: str, conn: int, raw: bytes) -> int:
        assert conn in self.open
        self.calls.append((name, conn, raw))
        rc, server_error = self.topic_answers.pop(0) if self.topic_answers else (t.RRC_OK, 0)
        self.last_error[conn] = server_error
        return rc

    def add_topic(self, name: str, **fields: object) -> t.TopicInfo:
        info = t.TopicInfo(
            name=name.encode(),
            group=b"default",
            topic_id=len(self.topics) + 1,
            partitions=1,
            settings_version=1,
            ext_version=1,
        )

        for key, value in fields.items():
            setattr(info, key, value)

        self.topics[info.name] = info
        return info

    def topic_create(
        self, conn: int, name: bytes, options: t.TopicOptions
    ) -> tuple[int, t.TopicCreated]:
        rc = self._topic_call("create", conn, name)

        if rc != t.RRC_OK:
            return rc, t.TopicCreated()

        self.created.append(options)
        info = self.add_topic(name.decode(), partitions=options.partitions or 1)

        if self.vanish_on_create:
            del self.topics[name]

        return rc, t.TopicCreated(topic_id=info.topic_id, log_index=7)

    def topic_list(self, conn: int, pattern: bytes) -> tuple[int, list[t.TopicInfo]]:
        rc = self._topic_call("list", conn, pattern)

        if rc != t.RRC_OK:
            return rc, []

        def matches(name: bytes) -> bool:
            if pattern in (b"", b"*"):
                return True

            if pattern.endswith(b"*"):
                return name.startswith(pattern[:-1])

            return name == pattern

        return rc, [t.TopicInfo.from_buffer_copy(i) for n, i in self.topics.items() if matches(n)]

    def topic_drop(self, conn: int, name: bytes, dry_run: bool) -> tuple[int, t.TopicDropInfo]:
        rc = self._topic_call("drop", conn, name)

        if rc != t.RRC_OK:
            return rc, t.TopicDropInfo()

        self.dropped.append(dry_run)
        return rc, t.TopicDropInfo.from_buffer_copy(self.drop_info)

    def topic_alter(
        self,
        conn: int,
        name: bytes,
        change: t.TopicChange,
        dry_run: bool,
        confirm_reduction: bool,
    ) -> tuple[int, t.TopicAlterInfo]:
        rc = self._topic_call("alter", conn, name)

        if rc != t.RRC_OK:
            return rc, t.TopicAlterInfo()

        self.altered.append((t.TopicChange.from_buffer_copy(change), dry_run, confirm_reduction))
        return rc, t.TopicAlterInfo.from_buffer_copy(self.alter_info)
