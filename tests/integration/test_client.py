"""Client against a real rrd and librr_client: connect, send and server_limits."""

from __future__ import annotations

import threading
from pathlib import Path

import pytest

from ratchetrelay import (
    Client,
    ConnectionFailedError,
    ErrorCode,
    MessageId,
    NodeAddress,
    OutgoingMessage,
    PublishResult,
    ServerError,
    TlsError,
)
from tests.integration.conftest import TOPIC, start_rrd
from tests.integration.local_rrd import SERVER_IDENTITY, LocalRrd, free_port

pytestmark = pytest.mark.integration


def _message(value: bytes = b"hello") -> OutgoingMessage:
    return OutgoingMessage(MessageId.random(), value)


def test_send_publishes_then_finds_the_duplicate(client: Client) -> None:
    message = _message()

    assert client.send(TOPIC, message) is PublishResult.PUBLISHED
    assert client.send(TOPIC, message) is PublishResult.DUPLICATE
    assert (
        client.send(TOPIC, OutgoingMessage(message.id, b"other value")) is PublishResult.DUPLICATE
    )


def test_server_limits(client: Client) -> None:
    limits = client.server_limits

    assert limits.max_message_bytes > 0
    assert limits.max_frame_bytes >= limits.max_message_bytes
    assert limits.transaction_max_bytes > 0
    assert limits.transaction_max_messages > 0
    assert limits.transaction_timeout.total_seconds() > 0


def test_peer_is_the_node_connected_to(client: Client, rrd: LocalRrd) -> None:
    assert client.peer == rrd.address


def test_unknown_topic(client: Client) -> None:
    with pytest.raises(ServerError) as caught:
        client.send("py-no-such-topic", _message())

    assert caught.value.code is ErrorCode.UNKNOWN_TOPIC
    assert not caught.value.retryable
    # The connection stays usable.
    assert client.send(TOPIC, _message()) is PublishResult.PUBLISHED


def test_wrong_server_identity(rrd: LocalRrd) -> None:
    with pytest.raises(TlsError):
        Client(rrd.address, rrd.client_tls(), "spiffe://example.org/node/other", timeout=5)


def test_server_refuses_a_stranger_certificate(rrd: LocalRrd) -> None:
    # With TLS 1.3 the server's alert comes on the first read, after the handshake, and librr_client
    # reports it as RRC_ERR_IO. When ratchet-server issue 265 makes it RRC_ERR_TLS, this fails:
    # expect TlsError then, and update the README's errors table.
    with pytest.raises(ConnectionFailedError):
        Client(rrd.address, rrd.stranger_tls(), SERVER_IDENTITY, timeout=5)


def test_first_node_dead_second_alive(rrd: LocalRrd) -> None:
    dead = NodeAddress("127.0.0.1", free_port())

    with Client([dead, rrd.address], rrd.client_tls(), SERVER_IDENTITY, timeout=5) as client:
        assert client.peer == rrd.address
        assert client.send(TOPIC, _message()) is PublishResult.PUBLISHED


def test_nothing_listening(rrd: LocalRrd) -> None:
    dead = [NodeAddress("127.0.0.1", free_port()), NodeAddress("127.0.0.1", free_port())]

    with pytest.raises(ConnectionFailedError) as caught:
        Client(dead, rrd.client_tls(), SERVER_IDENTITY, timeout=2)

    for node in dead:
        assert str(node) in str(caught.value)


def test_closed_client_refuses_requests(rrd: LocalRrd) -> None:
    client = Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY)
    client.close()

    assert client.closed

    with pytest.raises(RuntimeError, match="closed"):
        client.send(TOPIC, _message())

    client.close()


def test_reconnects_after_a_restart(build: Path, tmp_path: Path) -> None:
    with start_rrd(build, tmp_path) as server:
        server.create_topic(TOPIC)

        with Client(server.address, server.client_tls(), SERVER_IDENTITY, timeout=5) as client:
            assert client.send(TOPIC, _message()) is PublishResult.PUBLISHED
            server.stop()
            server.restart()

            # The old connection is gone: the first request finds out, and its outcome is
            # unknown, so it is not retried.
            with pytest.raises(ConnectionFailedError):
                client.send(TOPIC, _message())

            message = _message()

            assert client.send(TOPIC, message) is PublishResult.PUBLISHED
            assert client.send(TOPIC, message) is PublishResult.DUPLICATE


def test_sends_from_several_threads(client: Client) -> None:
    threads = 8
    per_thread = 25
    start = threading.Barrier(threads)
    results: list[list[PublishResult]] = [[] for _ in range(threads)]
    failures: list[BaseException] = []

    def work(index: int) -> None:
        try:
            start.wait()

            for _ in range(per_thread):
                results[index].append(client.send(TOPIC, _message()))
        except BaseException as e:
            failures.append(e)

    workers = [threading.Thread(target=work, args=(i,)) for i in range(threads)]

    for worker in workers:
        worker.start()

    for worker in workers:
        worker.join(60)

    assert not failures
    assert all(r == [PublishResult.PUBLISHED] * per_thread for r in results)
