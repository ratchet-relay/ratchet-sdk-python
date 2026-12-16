"""Subscriptions against a real rrd and librr_client."""

from __future__ import annotations

import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from ratchetrelay import (
    Batch,
    Client,
    ConnectionFailedError,
    ErrorCode,
    IncomingMessage,
    MessageId,
    OutgoingMessage,
    ServerError,
    Start,
    Subscription,
)
from tests.integration.conftest import TOPIC_PREFIX, start_rrd
from tests.integration.local_rrd import SERVER_IDENTITY, LocalRrd

pytestmark = pytest.mark.integration


def _topic(rrd: LocalRrd) -> str:
    name = f"{TOPIC_PREFIX}sub-{uuid.uuid4().hex[:12]}"
    rrd.create_topic(name)
    return name


def _name() -> str:
    return f"py-sub-{uuid.uuid4().hex[:12]}"


def _publish(client: Client, topic: str, *values: bytes) -> list[MessageId]:
    ids = []

    for value in values:
        message = OutgoingMessage(MessageId.random(), value)
        client.send(topic, message)
        ids.append(message.id)

    return ids


def _collect(
    sub: Subscription, count: int, timeout: float = 10.0
) -> list[tuple[Batch, IncomingMessage]]:
    """(batch, message) for the next count messages."""
    found: list[tuple[Batch, IncomingMessage]] = []
    deadline = time.monotonic() + timeout

    while len(found) < count:
        left = deadline - time.monotonic()
        assert left > 0, f"only {len(found)} of {count} messages came"
        batch = sub.poll(left)

        if batch is not None:
            found.extend((batch, d) for d in batch)

    return found


def test_consumes_what_was_published(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    before = datetime.now(timezone.utc) - timedelta(seconds=5)
    ids = _publish(client, topic, b"one", b"", b"three")

    with client.subscribe(topic, _name()) as sub:
        got = [d for _, d in _collect(sub, 3)]

        assert sub.topic == topic
        assert sub.peer == rrd.address
        assert sub.reconnects == 0

    assert [d.sequence for d in got] == [1, 2, 3]
    assert [d.message_id for d in got] == ids
    assert [d.value for d in got] == [b"one", b"", b"three"]
    assert all(before <= d.commit_time <= datetime.now(timezone.utc) for d in got)
    assert all(d.schema_version == 0 and not d.redelivered for d in got)
    assert sub.closed


def test_an_acknowledged_place_is_kept(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a", b"b", b"c")

    with client.subscribe(topic, name) as sub:
        batch, _ = _collect(sub, 3)[0]
        batch.ack_to(2)

    with client.subscribe(topic, name) as sub:
        assert [d.sequence for _, d in _collect(sub, 1)] == [3]


def test_messages_not_acknowledged_come_again(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a", b"b")

    with client.subscribe(topic, name) as sub:
        _collect(sub, 2)

    with client.subscribe(topic, name) as sub:
        again = [d for _, d in _collect(sub, 2)]

    assert [d.sequence for d in again] == [1, 2]
    # The same node sent them before.
    assert all(d.redelivered for d in again)


def test_ack_covers_the_batch(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a", b"b")

    with client.subscribe(topic, name) as sub:
        batches = {id(b): b for b, _ in _collect(sub, 2)}

        for batch in batches.values():
            batch.ack()

    _publish(client, topic, b"c")

    with client.subscribe(topic, name) as sub:
        assert [d.value for _, d in _collect(sub, 1)] == [b"c"]


def test_latest_skips_what_is_there(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    _publish(client, topic, b"old", b"old")

    with client.subscribe(topic, _name(), start=Start.LATEST) as sub:
        assert sub.poll(0.5) is None
        _publish(client, topic, b"new")
        got = [d for _, d in _collect(sub, 1)]

    assert [(d.sequence, d.value) for d in got] == [(3, b"new")]


def test_a_batch_holds_at_most_batch_max_messages(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    _publish(client, topic, *(bytes([i]) for i in range(5)))

    with client.subscribe(topic, _name(), batch_max_messages=2) as sub:
        got = _collect(sub, 5)

    assert all(len(batch) <= 2 for batch, _ in got)
    assert [d.sequence for _, d in got] == [1, 2, 3, 4, 5]


def test_a_second_subscription_of_a_name_stands_by(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a")
    first = client.subscribe(topic, name)

    try:
        _collect(first, 1)[0][0].ack()

        with client.subscribe(topic, name) as second:
            _publish(client, topic, b"b")
            assert second.poll(1.0) is None
            first.close()
            assert [d.value for _, d in _collect(second, 1)] == [b"b"]
    finally:
        first.close()


def test_unknown_topic_is_refused(client: Client) -> None:
    with pytest.raises(ServerError) as caught:
        client.subscribe(f"{TOPIC_PREFIX}no-such-topic", _name())

    assert caught.value.code is ErrorCode.UNKNOWN_TOPIC


def test_consume_needs_a_grant(rrd: LocalRrd) -> None:
    topic = _topic(rrd)

    with (
        Client(rrd.address, rrd.peer_tls(), SERVER_IDENTITY) as peer,
        pytest.raises(ServerError) as caught,
    ):
        peer.subscribe(topic, _name())

    assert caught.value.code is ErrorCode.DENIED


def test_ping_and_a_short_keepalive(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)

    with client.subscribe(topic, _name(), keepalive=0.2) as sub:
        sub.ping()
        assert sub.poll(1.0) is None
        assert sub.reconnects == 0


def test_reconnects_after_the_node_restarts(build: Path, tmp_path: Path) -> None:
    with start_rrd(build, tmp_path) as rrd:
        topic = _topic(rrd)

        with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY) as client:
            _publish(client, topic, b"a", b"b")

        with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY, timeout=2.0) as client:
            sub = client.subscribe(topic, _name(), keepalive=0.5)

        with sub:
            _collect(sub, 2)
            rrd.stop()

            # Down: the poll keeps trying, then gives up with a retryable error.
            with pytest.raises(ConnectionFailedError) as caught:
                sub.poll(1.0)

            assert caught.value.retryable
            rrd.restart()
            # Not acknowledged: they come again. The restarted node does not remember sending
            # them, so they are not marked redelivered.
            again = [d for _, d in _collect(sub, 2, timeout=20.0)]

            assert [d.sequence for d in again] == [1, 2]
            assert sub.reconnects >= 1
            assert not any(d.redelivered for d in again)
