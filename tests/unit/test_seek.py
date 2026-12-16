"""Seek and Subscription.seek over a fake librr_client."""

from __future__ import annotations

import pickle
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

import pytest

from ratchetrelay import (
    Client,
    ErrorCode,
    RequestTimeoutError,
    Seek,
    ServerError,
    SubscriptionEndedError,
    TlsConfig,
    TlsError,
)
from ratchetrelay._native import types as t
from tests.unit.conftest import Clock
from tests.unit.fake_native import IDENTITY, FakeNative, message

SERVER = t.RRC_ERR_SERVER
UTC = timezone.utc


@pytest.fixture
def client(native: FakeNative, tls: TlsConfig) -> Iterator[Client]:
    with Client(["a:1", "b:2"], tls, IDENTITY, timeout=10) as c:
        yield c


# Seek values


def test_the_positions() -> None:
    assert Seek.earliest() == Seek.earliest()
    assert Seek.sequence(5) == Seek.sequence(5)
    assert Seek.sequence(5) != Seek.sequence(6)
    assert hash(Seek.latest()) == hash(Seek.latest())
    assert pickle.loads(pickle.dumps(Seek.sequence(7))) == Seek.sequence(7)
    assert repr(Seek.earliest()) == "Seek.earliest()"
    assert repr(Seek.latest()) == "Seek.latest()"
    assert repr(Seek.sequence(3)) == "Seek.sequence(3)"
    assert repr(Seek.time(datetime(2026, 1, 2, tzinfo=UTC))) == (
        "Seek.time(2026-01-02T00:00:00+00:00)"
    )


def test_time_is_microseconds_since_1970() -> None:
    when = datetime(2026, 12, 15, 10, 30, 1, 123456, tzinfo=UTC)
    micros = int((when - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds()) * 1_000_000 + 123456

    assert Seek.time(when)._value == micros
    assert Seek.time(datetime(1970, 1, 1, tzinfo=UTC))._value == 0
    # Another zone: the same instant.
    east = when.astimezone(timezone(timedelta(hours=5, minutes=30)))
    assert Seek.time(east) == Seek.time(when)


@pytest.mark.parametrize(
    ("make", "error"),
    [
        (lambda: Seek.sequence(0), ValueError),
        (lambda: Seek.sequence(-1), ValueError),
        (lambda: Seek.sequence(2**64), ValueError),
        (lambda: Seek.sequence(True), TypeError),
        (lambda: Seek.sequence(1.0), TypeError),  # type: ignore[arg-type]
        (lambda: Seek.time(datetime(2026, 1, 1)), TypeError),
        (lambda: Seek.time(datetime(1969, 12, 31, 23, 59, 59, tzinfo=UTC)), ValueError),
        (lambda: Seek.time(1_700_000_000), TypeError),  # type: ignore[arg-type]
        (lambda: Seek("nowhere"), ValueError),
        (lambda: Seek("earliest", 3), ValueError),
        (lambda: Seek("sequence", "1"), TypeError),  # type: ignore[arg-type]
    ],
)
def test_bad_positions(make: object, error: type[Exception]) -> None:
    with pytest.raises(error):
        make()  # type: ignore[operator]


def test_the_largest_sequence() -> None:
    assert Seek.sequence(2**64 - 1)._value == 2**64 - 1


def test_seek_takes_only_a_seek(client: Client, native: FakeNative) -> None:
    sub = client.subscribe("t", "n")

    with pytest.raises(TypeError):
        sub.seek(5)  # type: ignore[arg-type]

    assert native.seeks == []


# Subscription.seek


@pytest.mark.parametrize(
    ("position", "c"),
    [
        (Seek.earliest(), (t.RRC_SEEK_EARLIEST, 0)),
        (Seek.latest(), (t.RRC_SEEK_LATEST, 0)),
        (Seek.sequence(42), (t.RRC_SEEK_SEQUENCE, 42)),
        (Seek.time(datetime(1970, 1, 1, 0, 0, 1, tzinfo=UTC)), (t.RRC_SEEK_TIME, 1_000_000)),
    ],
)
def test_seek_passes_the_position_and_returns_the_cursor(
    client: Client, native: FakeNative, position: Seek, c: tuple[int, int]
) -> None:
    native.seek_answers = [(t.RRC_OK, 0, 41)]
    sub = client.subscribe("t", "n")

    assert sub.seek(position) == 41
    assert native.seeks == [c]


@pytest.mark.parametrize("code", [ErrorCode.BUSY, ErrorCode.NO_LEADER])
def test_busy_and_no_leader_seek_again(
    client: Client, native: FakeNative, clock: Clock, code: ErrorCode
) -> None:
    native.seek_answers = [(SERVER, code, 0), (SERVER, code, 0), (t.RRC_OK, 0, 9)]
    sub = client.subscribe("t", "n")

    assert sub.seek(Seek.latest()) == 9
    assert native.consumer_calls == ["seek"] * 3
    assert clock.sleeps == [0.1, 0.2]


def test_busy_raises_when_the_client_timeout_ends(
    native: FakeNative, tls: TlsConfig, clock: Clock
) -> None:
    native.seek_answers = [(SERVER, ErrorCode.BUSY, 0)] * 50

    with Client("a:1", tls, IDENTITY, timeout=2) as c:
        sub = c.subscribe("t", "n")

        with pytest.raises(ServerError) as caught:
            sub.seek(Seek.latest())

    assert caught.value.code is ErrorCode.BUSY
    assert caught.value.retryable
    assert clock.now < 2


@pytest.mark.parametrize(
    "lost",
    [(t.RRC_ERR_IO, 0), (SERVER, ErrorCode.STOPPING), (SERVER, ErrorCode.NOT_ACCEPTING)],
)
def test_a_closed_connection_reconnects_then_seeks_again(
    client: Client, native: FakeNative, clock: Clock, lost: tuple[int, int]
) -> None:
    native.seek_answers = [(*lost, 0), (t.RRC_OK, 0, 3)]
    # The reconnect delivers a batch, which the seek moves past.
    native.next_answers = [(t.RRC_OK, 0, [message(1)])]
    sub = client.subscribe("t", "n")

    assert sub.seek(Seek.sequence(4)) == 3
    assert native.consumer_calls == ["seek", "next", "seek"]
    # A short window: long enough for the round to reach more than its first node.
    assert native.next_timeouts == [100]
    assert sub.poll(0) is None


def test_a_failed_reconnect_waits_and_tries_again(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(t.RRC_ERR_IO, 0, 0), (t.RRC_OK, 0, 0)]
    native.next_answers = [
        (t.RRC_ERR_IO, 0, []),
        (SERVER, ErrorCode.BUSY, []),
        (t.RRC_OK, 0, []),
    ]
    sub = client.subscribe("t", "n")
    sub.seek(Seek.earliest())

    assert native.consumer_calls == ["seek", "next", "next", "next", "seek"]
    assert clock.sleeps == [0.1, 0.2]


def test_a_reconnect_that_never_works_raises_within_the_timeout(
    native: FakeNative, tls: TlsConfig, clock: Clock
) -> None:
    native.seek_answers = [(t.RRC_ERR_IO, 0, 0)]
    native.next_answers = [(t.RRC_ERR_IO, 0, [])] * 50

    with Client("a:1", tls, IDENTITY, timeout=3) as c:
        sub = c.subscribe("t", "n")

        with pytest.raises(Exception) as caught:
            sub.seek(Seek.earliest())

    assert type(caught.value).__name__ == "ConnectionFailedError"
    assert clock.now < 3


def test_a_reconnect_that_ends_the_subscription_raises(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(t.RRC_ERR_IO, 0, 0)]
    native.next_answers = [(t.RRC_ERR_ENDED, ErrorCode.TOPIC_DELETED, [])]
    sub = client.subscribe("t", "n")

    with pytest.raises(SubscriptionEndedError) as caught:
        sub.seek(Seek.earliest())

    assert caught.value.code is ErrorCode.TOPIC_DELETED

    with pytest.raises(SubscriptionEndedError):
        sub.seek(Seek.earliest())

    assert native.consumer_calls == ["seek", "next"]


def test_a_reconnect_tls_failure_raises_at_once(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(t.RRC_ERR_IO, 0, 0)]
    native.next_answers = [(t.RRC_ERR_TLS, 0, [])]
    sub = client.subscribe("t", "n")

    with pytest.raises(TlsError):
        sub.seek(Seek.earliest())

    assert clock.sleeps == []


def test_a_timeout_raises_at_once(client: Client, native: FakeNative, clock: Clock) -> None:
    native.seek_answers = [(t.RRC_ERR_TIMEOUT, 0, 0)]
    sub = client.subscribe("t", "n")

    with pytest.raises(RequestTimeoutError):
        sub.seek(Seek.earliest())

    assert native.consumer_calls == ["seek"]


def test_ended_on_the_seek_sticks(client: Client, native: FakeNative, clock: Clock) -> None:
    native.seek_answers = [(t.RRC_ERR_ENDED, ErrorCode.TOPIC_DELETED, 0)]
    sub = client.subscribe("t", "n")

    with pytest.raises(SubscriptionEndedError):
        sub.seek(Seek.earliest())

    with pytest.raises(SubscriptionEndedError):
        sub.poll(0)

    assert native.consumer_calls == ["seek"]


def test_a_closed_subscription_refuses_a_seek(client: Client, native: FakeNative) -> None:
    sub = client.subscribe("t", "n")
    sub.close()

    with pytest.raises(SubscriptionEndedError):
        sub.seek(Seek.earliest())

    assert native.seeks == []


@pytest.mark.parametrize(
    "code", [ErrorCode.CURSOR_BEHIND_RETENTION, ErrorCode.DENIED, ErrorCode.UNKNOWN_TOPIC]
)
def test_other_refusals_raise_and_keep_the_subscription(
    client: Client, native: FakeNative, clock: Clock, code: ErrorCode
) -> None:
    native.seek_answers = [(SERVER, code, 0), (t.RRC_OK, 0, 5)]
    sub = client.subscribe("t", "n")

    with pytest.raises(ServerError) as caught:
        sub.seek(Seek.sequence(1))

    assert caught.value.code is code
    assert clock.sleeps == []
    assert sub.seek(Seek.sequence(6)) == 5


# BAD_REQUEST while a new consumer settles


def test_bad_request_right_after_the_open_is_tried_again(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(SERVER, ErrorCode.BAD_REQUEST, 0)] * 3 + [(t.RRC_OK, 0, 0)]
    sub = client.subscribe("t", "n")
    sub.seek(Seek.earliest())

    assert native.consumer_calls == ["seek"] * 4
    assert clock.sleeps == [0.005, 0.01, 0.02]


def test_bad_request_settles_for_about_a_second(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(SERVER, ErrorCode.BAD_REQUEST, 0)] * 100
    sub = client.subscribe("t", "n")

    with pytest.raises(ServerError) as caught:
        sub.seek(Seek.sequence(99))

    assert caught.value.code is ErrorCode.BAD_REQUEST
    assert not caught.value.retryable
    assert clock.now == pytest.approx(1.0)
    assert max(clock.sleeps) == 0.1


def test_bad_request_after_the_settle_raises_at_once(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(SERVER, ErrorCode.BAD_REQUEST, 0)]
    sub = client.subscribe("t", "n")
    clock.wait(1.5)

    with pytest.raises(ServerError):
        sub.seek(Seek.sequence(99))

    assert native.consumer_calls == ["seek"]


def test_bad_request_after_a_batch_raises_at_once(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.next_answers = [(t.RRC_OK, 0, [message(1)])]
    native.seek_answers = [(SERVER, ErrorCode.BAD_REQUEST, 0)]
    sub = client.subscribe("t", "n")
    sub.poll(0)

    with pytest.raises(ServerError):
        sub.seek(Seek.sequence(99))

    assert native.consumer_calls == ["next", "seek"]


def test_bad_request_after_a_seek_raises_at_once(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.seek_answers = [(t.RRC_OK, 0, 0), (SERVER, ErrorCode.BAD_REQUEST, 0)]
    sub = client.subscribe("t", "n")
    sub.seek(Seek.earliest())

    with pytest.raises(ServerError):
        sub.seek(Seek.sequence(99))

    assert native.consumer_calls == ["seek", "seek"]


def test_a_library_reconnect_settles_again(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.next_answers = [(t.RRC_OK, 0, [message(1)]), (t.RRC_OK, 0, [])]
    native.next_reconnects = [False, True]
    native.seek_answers = [(SERVER, ErrorCode.BAD_REQUEST, 0), (t.RRC_OK, 0, 0)]
    sub = client.subscribe("t", "n")
    sub.poll(0)
    clock.wait(5)
    # This poll reconnected: the new consumer is not the active one yet.
    sub.poll(0)
    sub.seek(Seek.earliest())

    assert native.consumer_calls == ["next", "next", "seek", "seek"]
    assert sub.reconnects == 1


def test_a_reconnect_inside_the_seek_settles_again(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.next_answers = [(t.RRC_OK, 0, [message(1)]), (t.RRC_OK, 0, [])]
    native.next_reconnects = [False, True]
    native.seek_answers = [
        (t.RRC_ERR_IO, 0, 0),
        (SERVER, ErrorCode.BAD_REQUEST, 0),
        (t.RRC_OK, 0, 0),
    ]
    sub = client.subscribe("t", "n")
    sub.poll(0)
    clock.wait(5)
    sub.seek(Seek.earliest())

    assert native.consumer_calls == ["next", "seek", "next", "seek", "seek"]
