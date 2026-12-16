"""Seek, a topic deleted while subscribed, and the server's keepalive, against a real rrd."""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from ratchetrelay import (
    Batch,
    Client,
    ErrorCode,
    Seek,
    ServerError,
    Subscription,
    SubscriptionEndedError,
)
from tests.integration.conftest import TOPIC_PREFIX, start_rrd
from tests.integration.local_rrd import SERVER_IDENTITY, LocalRrd
from tests.integration.test_subscriptions import _collect, _name, _publish, _topic

pytestmark = pytest.mark.integration


def _values(sub: Subscription, timeout: float = 5.0) -> list[tuple[int, bytes]]:
    """(sequence, value) of the next batch, or [] when none came."""
    batch = sub.poll(timeout)
    return [] if batch is None else [(d.sequence, d.value) for d in batch]


@pytest.fixture
def five(client: Client, rrd: LocalRrd) -> Iterator[tuple[str, list[datetime], Subscription]]:
    """A topic with a to e (d and e committed 20 ms after c), a subscription that took them all,
    and their commit times."""
    topic = _topic(rrd)
    _publish(client, topic, b"a", b"b", b"c")
    time.sleep(0.02)
    _publish(client, topic, b"d", b"e")

    with client.subscribe(topic, _name()) as sub:
        times = [d.commit_time for _, d in _collect(sub, 5)]
        yield topic, times, sub


def test_seek_to_a_sequence(five: tuple[str, list[datetime], Subscription]) -> None:
    _, _, sub = five

    assert sub.seek(Seek.sequence(4)) == 3
    assert _values(sub) == [(4, b"d"), (5, b"e")]
    assert sub.seek(Seek.sequence(2)) == 1
    assert _values(sub) == [(2, b"b"), (3, b"c"), (4, b"d"), (5, b"e")]


def test_seek_to_the_earliest(five: tuple[str, list[datetime], Subscription]) -> None:
    _, _, sub = five

    assert sub.seek(Seek.earliest()) == 0
    assert [s for s, _ in _values(sub)] == [1, 2, 3, 4, 5]


def test_seek_to_a_time(five: tuple[str, list[datetime], Subscription]) -> None:
    _, times, sub = five

    sub.seek(Seek.time(times[3]))
    assert [s for s, _ in _values(sub)] == [4, 5]
    sub.seek(Seek.time(times[2] + timedelta(microseconds=1)))
    assert [s for s, _ in _values(sub)] == [4, 5]
    sub.seek(Seek.time(datetime(2000, 1, 1, tzinfo=timezone.utc)))
    assert [s for s, _ in _values(sub)] == [1, 2, 3, 4, 5]


def test_a_time_after_the_last_message_is_the_latest(
    client: Client, five: tuple[str, list[datetime], Subscription]
) -> None:
    topic, _, sub = five

    assert sub.seek(Seek.time(datetime.now(timezone.utc) + timedelta(hours=1))) == 5
    assert _values(sub, 0.3) == []
    _publish(client, topic, b"f")
    assert _values(sub) == [(6, b"f")]


def test_seek_to_the_latest(client: Client, five: tuple[str, list[datetime], Subscription]) -> None:
    topic, _, sub = five

    assert sub.seek(Seek.latest()) == 5
    assert _values(sub, 0.3) == []
    _publish(client, topic, b"f")
    assert _values(sub) == [(6, b"f")]


def test_one_past_the_end_is_refused_and_the_subscription_stays(
    five: tuple[str, list[datetime], Subscription],
) -> None:
    _, _, sub = five

    # The sequence after the last waits for the next message.
    assert sub.seek(Seek.sequence(6)) == 5
    assert _values(sub, 0.3) == []

    with pytest.raises(ServerError) as caught:
        sub.seek(Seek.sequence(7))

    assert caught.value.code is ErrorCode.BAD_REQUEST
    assert not caught.value.retryable
    assert sub.seek(Seek.sequence(5)) == 4
    assert _values(sub) == [(5, b"e")]


def test_a_batch_from_before_a_seek_acknowledges_nothing(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a", b"b", b"c")

    with client.subscribe(topic, name) as sub:
        first = sub.poll(5)
        assert isinstance(first, Batch)
        sub.seek(Seek.sequence(1))
        first.ack()

    with client.subscribe(topic, name) as sub:
        assert _values(sub)[0][0] == 1


def test_a_seek_is_stored_for_the_name(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a", b"b", b"c")

    with client.subscribe(topic, name) as sub:
        sub.seek(Seek.sequence(3))

    with client.subscribe(topic, name) as sub:
        assert _values(sub) == [(3, b"c")]


def test_a_seek_right_after_subscribe(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    _publish(client, topic, b"a", b"b")

    for _ in range(5):
        with client.subscribe(topic, _name()) as sub:
            assert sub.seek(Seek.sequence(2)) == 1
            assert _values(sub) == [(2, b"b")]


def test_a_standby_cannot_seek(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    name = _name()
    _publish(client, topic, b"a")

    with client.subscribe(topic, name) as first:
        _collect(first, 1)

        with client.subscribe(topic, name) as second:
            started = time.monotonic()

            with pytest.raises(ServerError) as caught:
                second.seek(Seek.earliest())

            # Tried again while it might have been settling, then given up.
            assert 0.9 <= time.monotonic() - started < 5
            assert caught.value.code is ErrorCode.BAD_REQUEST


def test_a_seek_reconnects_after_the_node_restarts(build: Path, tmp_path: Path) -> None:
    with start_rrd(build, tmp_path) as rrd:
        topic = _topic(rrd)

        with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY, timeout=10.0) as client:
            _publish(client, topic, b"a", b"b", b"c")
            sub = client.subscribe(topic, _name())

        with sub:
            _collect(sub, 3)
            rrd.stop()
            rrd.restart()

            assert sub.seek(Seek.sequence(3)) == 2
            assert sub.reconnects >= 1
            assert _values(sub) == [(3, b"c")]


# The topic is deleted


def test_a_deleted_topic_ends_the_subscription(client: Client, rrd: LocalRrd) -> None:
    topic = _topic(rrd)
    _publish(client, topic, b"a")
    sub = client.subscribe(topic, _name())

    with sub:
        batch, _ = _collect(sub, 1)[0]
        _delete(client, topic)

        with pytest.raises(SubscriptionEndedError) as caught:
            sub.poll(10)

        assert caught.value.code is ErrorCode.TOPIC_DELETED
        assert not caught.value.retryable

        # Every later call raises again, and an ack is quiet.
        for call in (lambda: sub.poll(0), sub.take, lambda: sub.seek(Seek.earliest()), sub.ping):
            with pytest.raises(SubscriptionEndedError) as again:
                call()

            assert again.value.code is ErrorCode.TOPIC_DELETED

        with pytest.raises(SubscriptionEndedError):
            batch.ack()

    with pytest.raises(SubscriptionEndedError):
        sub.poll(0)


def _delete(client: Client, topic: str) -> None:
    """Delete the topic, again while the server answers BUSY."""
    deadline = time.monotonic() + 10

    while True:
        try:
            client.admin.topics.delete(topic)
            return
        except ServerError as e:
            if e.code is not ErrorCode.BUSY or time.monotonic() > deadline:
                raise

        time.sleep(0.05)


# The server's keepalive: with client_keepalive_ms 1000 it cuts a client silent for 3 s.


@pytest.fixture(scope="module")
def keepalive_rrd(build: Path, tmp_path_factory: pytest.TempPathFactory) -> Iterator[LocalRrd]:
    settings = {"server": {"client_keepalive_ms": "1000"}}

    with start_rrd(build, tmp_path_factory.mktemp("keepalive"), settings) as server:
        yield server


def test_a_silent_subscription_is_cut_and_reconnects(keepalive_rrd: LocalRrd) -> None:
    rrd = keepalive_rrd
    topic = f"{TOPIC_PREFIX}keepalive-{uuid.uuid4().hex[:12]}"
    rrd.create_topic(topic)

    with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY) as client:
        _publish(client, topic, b"a", b"b")

        with client.subscribe(topic, _name()) as sub:
            batch, _ = _collect(sub, 2)[0]
            # Working on the batch without a call: the server pings, hears nothing, and cuts.
            time.sleep(4.5)
            batch.ack()
            # The ack went nowhere: the messages come again on the new connection.
            again = [d.sequence for _, d in _collect(sub, 2)]

            assert again == [1, 2]
            assert sub.reconnects >= 1


def test_ping_keeps_a_busy_subscription(keepalive_rrd: LocalRrd) -> None:
    rrd = keepalive_rrd
    topic = f"{TOPIC_PREFIX}keepalive-{uuid.uuid4().hex[:12]}"
    rrd.create_topic(topic)

    with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY) as client:
        _publish(client, topic, b"a", b"b")

        with client.subscribe(topic, _name()) as sub:
            batch, _ = _collect(sub, 2)[0]

            for _ in range(9):
                time.sleep(0.5)
                sub.ping()

            batch.ack()

            assert sub.poll(1.0) is None
            assert sub.reconnects == 0
