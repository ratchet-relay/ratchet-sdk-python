"""Client against a fake librr_client: argument checks, failover, reconnects and retries."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from ratchetrelay import (
    Client,
    ConnectionFailedError,
    ErrorCode,
    Message,
    MessageId,
    NodeAddress,
    PublishResult,
    ServerError,
    TlsConfig,
    TlsError,
)
from ratchetrelay._native import library
from ratchetrelay._native import types as t

IDENTITY = "spiffe://example.org/node/*"
NOT_TAKEN = {ErrorCode.BUSY, ErrorCode.STOPPING, ErrorCode.NO_LEADER}


@dataclass
class FakeNative:
    """librr_client as the client sees it. A node answers each connect with the next entry of
    its refusals (the last one repeats; RRC_OK connects), or connects when it has none. Each
    publish answers the next entry of answers, or succeeds."""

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


@pytest.fixture
def tls(tmp_path: Path) -> TlsConfig:
    for name in ("client.pem", "client.key", "ca.pem"):
        (tmp_path / name).write_text("x")

    return TlsConfig(tmp_path / "client.pem", tmp_path / "client.key", tmp_path / "ca.pem")


@pytest.fixture
def native(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeNative]:
    fake = FakeNative()
    monkeypatch.setattr(library, "load", lambda: fake)
    yield fake


@pytest.fixture
def no_library(monkeypatch: pytest.MonkeyPatch) -> None:
    def load() -> None:
        raise AssertionError("the library was loaded before the arguments were checked")

    monkeypatch.setattr(library, "load", load)


def _message(value: bytes = b"v") -> Message:
    return Message(MessageId.from_parts("m"), value)


# Arguments are checked before the library is loaded.


@pytest.mark.usefixtures("no_library")
@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"nodes": []}, ValueError),
        ({"nodes": "nohost"}, ValueError),
        ({"nodes": [1]}, TypeError),
        ({"server_identity": ""}, ValueError),
        ({"server_identity": "*"}, ValueError),
        ({"server_identity": "spiffe://*/node"}, ValueError),
        ({"server_identity": b"spiffe://x"}, TypeError),
        ({"timeout": 0}, ValueError),
        ({"timeout": -1}, ValueError),
        ({"timeout": 5_000_000}, ValueError),
        ({"max_redirects": 0}, ValueError),
        ({"max_redirects": True}, TypeError),
        ({"tls": "tls"}, TypeError),
    ],
)
def test_bad_arguments(tls: TlsConfig, kwargs: dict[str, object], error: type[Exception]) -> None:
    args: dict[str, object] = {"nodes": "n1:1", "tls": tls, "server_identity": IDENTITY}
    args.update(kwargs)

    with pytest.raises(error):
        Client(**args)  # type: ignore[arg-type]


@pytest.mark.usefixtures("no_library")
def test_unreadable_tls_file(tmp_path: Path) -> None:
    (tmp_path / "client.pem").write_text("x")
    tls = TlsConfig(tmp_path / "client.pem", tmp_path / "missing.key", tmp_path / "ca.pem")

    with pytest.raises(TlsError, match="client key"):
        Client("n1:1", tls, IDENTITY)


# Connecting.


def test_connects_to_the_first_node(native: FakeNative, tls: TlsConfig) -> None:
    with Client(["n1:1", NodeAddress("n2", 2), "n1:1"], tls, IDENTITY) as client:
        assert client.nodes == (NodeAddress("n1", 1), NodeAddress("n2", 2))
        assert native.connects == [("n1", 1)]
        assert client.peer == NodeAddress("n1", 1)
        assert repr(client) == "Client([n1:1, n2:2])"

    assert client.closed
    assert native.open == {}


def test_tries_the_next_node(native: FakeNative, tls: TlsConfig) -> None:
    native.refusals[("n1", 1)] = [(t.RRC_ERR_IO, t.RRC_SRV_NONE)]

    with Client(["n1:1", "n2:2"], tls, IDENTITY) as client:
        assert native.connects == [("n1", 1), ("n2", 2)]
        assert client.peer == NodeAddress("n2", 2)


def test_names_every_node_when_none_answers(native: FakeNative, tls: TlsConfig) -> None:
    native.refusals[("n1", 1)] = [(t.RRC_ERR_IO, t.RRC_SRV_NONE)]
    native.refusals[("n2", 2)] = [(t.RRC_ERR_TLS, t.RRC_SRV_NONE)]

    with pytest.raises(TlsError) as caught:
        Client(["n1:1", "n2:2"], tls, IDENTITY)

    assert "connect to n1:1" in str(caught.value)
    assert "connect to n2:2" in str(caught.value)
    assert native.connects == [("n1", 1), ("n2", 2)]


def test_a_connection_failure_is_not_retried(native: FakeNative, tls: TlsConfig) -> None:
    native.refusals[("n1", 1)] = [(t.RRC_ERR_IO, t.RRC_SRV_NONE)]

    with pytest.raises(ConnectionFailedError):
        Client("n1:1", tls, IDENTITY)

    assert native.connects == [("n1", 1)]


def test_a_stopping_cluster_is_tried_again(native: FakeNative, tls: TlsConfig) -> None:
    stopping = (t.RRC_ERR_SERVER, ErrorCode.STOPPING)
    native.refusals[("n1", 1)] = [stopping, stopping, (t.RRC_OK, 0)]
    native.refusals[("n2", 2)] = [(t.RRC_ERR_SERVER, ErrorCode.NOT_ACCEPTING), (t.RRC_OK, 0)]

    with Client(["n1:1", "n2:2"], tls, IDENTITY, timeout=5) as client:
        # The first pass is refused by both nodes; the second pass finds n2 taking connections.
        assert native.connects == [("n1", 1), ("n2", 2), ("n1", 1), ("n2", 2)]
        assert client.peer == NodeAddress("n2", 2)


def test_a_refused_hello_is_raised_when_retry_is_off(native: FakeNative, tls: TlsConfig) -> None:
    native.refusals[("n1", 1)] = [(t.RRC_ERR_SERVER, ErrorCode.STOPPING)]

    with pytest.raises(ServerError) as caught:
        Client("n1:1", tls, IDENTITY, retry=False)

    assert caught.value.code is ErrorCode.STOPPING
    assert caught.value.not_taken


# Requests.


def test_send(native: FakeNative, tls: TlsConfig) -> None:
    message = _message(b"hello")
    native.answers = [(t.RRC_OK, 0, t.RRC_PUBLISH_OK), (t.RRC_OK, 0, t.RRC_PUBLISH_CONFLICT)]

    with Client("n1:1", tls, IDENTITY, timeout=2) as client:
        assert client.send("orders", message) is PublishResult.PUBLISHED
        assert client.send("orders", message) is PublishResult.DUPLICATE

    conn = native.published[0][0]
    assert native.published == [
        (conn, b"orders", message.id.bytes, b"hello"),
        (conn, b"orders", message.id.bytes, b"hello"),
    ]
    assert all(0 < ms <= 2000 for ms in native.timeouts)


@pytest.mark.parametrize(
    ("topic", "error"),
    [("", ValueError), ("x" * 256, ValueError), ("a\0b", ValueError), (1, TypeError)],
)
def test_send_checks_the_topic(
    native: FakeNative, tls: TlsConfig, topic: object, error: type[Exception]
) -> None:
    with Client("n1:1", tls, IDENTITY) as client, pytest.raises(error):
        client.send(topic, _message())  # type: ignore[arg-type]

    assert native.published == []


def test_send_checks_the_message(native: FakeNative, tls: TlsConfig) -> None:
    with Client("n1:1", tls, IDENTITY) as client, pytest.raises(TypeError):
        client.send("orders", b"value")  # type: ignore[arg-type]


def test_a_refusal_is_raised_with_its_code(native: FakeNative, tls: TlsConfig) -> None:
    native.answers = [(t.RRC_ERR_SERVER, ErrorCode.UNKNOWN_TOPIC, 0)]

    with Client("n1:1", tls, IDENTITY) as client:
        with pytest.raises(ServerError) as caught:
            client.send("orders", _message())

        assert caught.value.code is ErrorCode.UNKNOWN_TOPIC
        assert not caught.value.not_taken
        assert "send to orders on n1:1" in str(caught.value)
        # The connection stays.
        assert native.closed == []


def test_busy_is_tried_again(native: FakeNative, tls: TlsConfig) -> None:
    native.answers = [(t.RRC_ERR_SERVER, ErrorCode.BUSY, 0)]

    with Client("n1:1", tls, IDENTITY) as client:
        assert client.send("orders", _message()) is PublishResult.PUBLISHED

    assert len(native.published) == 2
    assert native.connects == [("n1", 1)]


def test_busy_is_raised_when_retry_is_off(native: FakeNative, tls: TlsConfig) -> None:
    native.answers = [(t.RRC_ERR_SERVER, ErrorCode.BUSY, 0)]

    with Client("n1:1", tls, IDENTITY, retry=False) as client, pytest.raises(ServerError):
        client.send("orders", _message())

    assert len(native.published) == 1


def test_no_leader_moves_to_another_node(native: FakeNative, tls: TlsConfig) -> None:
    native.answers = [(t.RRC_ERR_SERVER, ErrorCode.NO_LEADER, 0)]

    with Client(["n1:1", "n2:2"], tls, IDENTITY) as client:
        assert client.send("orders", _message()) is PublishResult.PUBLISHED
        assert client.peer == NodeAddress("n2", 2)

    assert native.connects == [("n1", 1), ("n2", 2)]


def test_a_lost_connection_is_raised_then_reopened_on_the_same_node(
    native: FakeNative, tls: TlsConfig
) -> None:
    native.answers = [(t.RRC_ERR_IO, 0, 0)]

    with Client(["n1:1", "n2:2"], tls, IDENTITY) as client:
        with pytest.raises(ConnectionFailedError):
            client.send("orders", _message())

        first = native.published[0][0]
        assert native.closed == [first]
        assert client.send("orders", _message()) is PublishResult.PUBLISHED

    assert native.connects == [("n1", 1), ("n1", 1)]


def test_a_timeout_keeps_the_connection(native: FakeNative, tls: TlsConfig) -> None:
    native.answers = [(t.RRC_ERR_TIMEOUT, 0, 0)]

    with Client("n1:1", tls, IDENTITY) as client:
        with pytest.raises(ConnectionFailedError):
            client.send("orders", _message())

        assert native.closed == []
        client.send("orders", _message())

    assert native.connects == [("n1", 1)]


def test_server_limits(native: FakeNative, tls: TlsConfig) -> None:
    with Client("n1:1", tls, IDENTITY) as client:
        limits = client.server_limits

    assert limits.max_message_bytes == 1000
    assert limits.max_frame_bytes == 2000
    assert limits.transaction_max_bytes == 3000
    assert limits.transaction_max_messages == 4
    assert limits.transaction_timeout.total_seconds() == 5


def test_a_closed_client_refuses_requests(native: FakeNative, tls: TlsConfig) -> None:
    client = Client("n1:1", tls, IDENTITY)
    client.close()
    client.close()
    assert len(native.closed) == 1
    assert repr(client) == "Client([n1:1], closed)"

    with pytest.raises(RuntimeError, match="closed"):
        client.send("orders", _message())


def test_a_dropped_client_closes_its_connection(native: FakeNative, tls: TlsConfig) -> None:
    client = Client("n1:1", tls, IDENTITY)
    del client
    assert native.open == {}
