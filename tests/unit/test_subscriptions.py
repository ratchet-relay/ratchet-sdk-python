"""Client.subscribe and Subscription over a fake librr_client."""

from __future__ import annotations

import gc
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

import pytest

from ratchetrelay import (
    Batch,
    Client,
    ConnectionFailedError,
    ErrorCode,
    IncomingMessage,
    MessageId,
    ProtocolError,
    RequestTimeoutError,
    ServerError,
    Start,
    Subscription,
    SubscriptionEndedError,
    TlsConfig,
    TlsError,
)
from ratchetrelay._impl import subscription
from ratchetrelay._native import types as t
from tests.unit.fake_native import IDENTITY, FakeNative, message

NODES = ["a:1", "b:2", "c:3"]
SERVER = t.RRC_ERR_SERVER


class Clock:
    """A test clock: sleeping and waiting in the fake library move it."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def wait(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock(native: FakeNative, monkeypatch: pytest.MonkeyPatch) -> Clock:
    c = Clock()
    monkeypatch.setattr(subscription, "_clock", c)
    monkeypatch.setattr(subscription, "_sleep", c.sleep)
    monkeypatch.setattr(subscription, "_jitter", lambda: 0.0)
    native.waited = c.wait
    return c


@pytest.fixture
def client(native: FakeNative, tls: TlsConfig) -> Iterator[Client]:
    with Client(NODES, tls, IDENTITY, timeout=0.5) as c:
        yield c


# Arguments


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"name": ""}, ValueError),
        ({"name": "x" * 128}, ValueError),
        ({"name": "a\0b"}, ValueError),
        ({"name": 5}, TypeError),
        ({"topic": ""}, ValueError),
        ({"start": "resume"}, TypeError),
        ({"batch_max_messages": 0}, ValueError),
        ({"batch_max_messages": 4097}, ValueError),
        ({"batch_max_messages": True}, TypeError),
        ({"batch_max_bytes": 0}, ValueError),
        ({"batch_max_bytes": 2**32}, ValueError),
        ({"keepalive": 0.05}, ValueError),
        ({"keepalive": 3601}, ValueError),
        ({"keepalive": "1"}, TypeError),
        ({"keepalive": True}, TypeError),
    ],
)
def test_bad_arguments_send_nothing(
    client: Client, native: FakeNative, kwargs: dict[str, object], error: type[Exception]
) -> None:
    args: dict[str, object] = {"topic": "t", "name": "n", **kwargs}

    with pytest.raises(error):
        client.subscribe(**args)  # type: ignore[arg-type]

    assert native.consumer_opens == []


def test_closed_client_refuses(client: Client, native: FakeNative) -> None:
    client.close()

    with pytest.raises(RuntimeError):
        client.subscribe("t", "n")


# Open


def test_open_passes_the_options_and_the_other_nodes(client: Client, native: FakeNative) -> None:
    client.subscribe(
        "orders",
        "billing",
        start=Start.LATEST,
        batch_max_messages=10,
        batch_max_bytes=4096,
        keepalive=timedelta(seconds=2),
    )
    (opened,) = native.consumer_opens

    assert opened.node == ("a", 1)
    assert (opened.topic, opened.name) == (b"orders", b"billing")
    assert (opened.batch_max_messages, opened.batch_max_bytes) == (10, 4096)
    assert (opened.start, opened.keepalive_ms) == (t.RRC_START_LATEST, 2000)
    assert opened.nodes == [("b", 2), ("c", 3)]
    # The client's whole timeout: it also bounds each try of a later reconnect.
    assert opened.timeout_ms == 500


def test_defaults_are_zero(client: Client, native: FakeNative) -> None:
    client.subscribe("t", "n")
    (opened,) = native.consumer_opens

    assert (opened.batch_max_messages, opened.batch_max_bytes, opened.keepalive_ms) == (0, 0, 0)
    assert opened.start == t.RRC_START_RESUME


@pytest.mark.parametrize(
    ("start", "c_start"),
    [(Start.RESUME, 0), (Start.EARLIEST, 1), (Start.LATEST, 2)],
)
def test_start(client: Client, native: FakeNative, start: Start, c_start: int) -> None:
    client.subscribe("t", "n", start=start)

    assert native.consumer_opens[0].start == c_start


def test_at_most_16_other_nodes(native: FakeNative, tls: TlsConfig) -> None:
    nodes = [f"n{i}:{i + 1}" for i in range(20)]

    with Client(nodes, tls, IDENTITY) as c:
        c.subscribe("t", "n")

    passed = native.consumer_opens[0].nodes
    assert len(passed) == t.RRC_CONSUMER_NODES_MAX
    assert passed[0] == ("n1", 2)


def test_a_single_node_passes_no_others(native: FakeNative, tls: TlsConfig) -> None:
    with Client("a:1", tls, IDENTITY) as c:
        c.subscribe("t", "n")

    assert native.consumer_opens[0].nodes == []


@pytest.mark.parametrize(
    "refusal",
    [
        (SERVER, ErrorCode.BUSY),
        (SERVER, ErrorCode.NO_LEADER),
        (SERVER, ErrorCode.STOPPING),
        (SERVER, ErrorCode.NOT_ACCEPTING),
        (t.RRC_ERR_IO, 0),
        (t.RRC_ERR_TIMEOUT, 0),
    ],
)
def test_open_moves_to_the_next_node(
    client: Client, native: FakeNative, refusal: tuple[int, int]
) -> None:
    native.refusals[("a", 1)] = [refusal]
    sub = client.subscribe("t", "n")

    assert [o.node for o in native.consumer_opens] == [("a", 1), ("b", 2)]
    assert [o.nodes for o in native.consumer_opens][1] == [("a", 1), ("c", 3)]
    assert sub.peer.port == 2


@pytest.mark.parametrize(
    "code", [ErrorCode.DENIED, ErrorCode.UNKNOWN_TOPIC, ErrorCode.CURSOR_BEHIND_RETENTION]
)
def test_open_refusal_for_good_raises_at_once(
    client: Client, native: FakeNative, code: ErrorCode
) -> None:
    native.refusals[("a", 1)] = [(SERVER, code)]

    with pytest.raises(ServerError) as caught:
        client.subscribe("t", "n")

    assert caught.value.code is code
    assert len(native.consumer_opens) == 1


def test_open_tls_failure_raises_at_once(client: Client, native: FakeNative) -> None:
    native.refusals[("a", 1)] = [(t.RRC_ERR_TLS, 0)]

    with pytest.raises(TlsError):
        client.subscribe("t", "n")

    assert len(native.consumer_opens) == 1


def test_open_passes_repeat_while_a_node_answers_later(client: Client, native: FakeNative) -> None:
    native.refusals[("a", 1)] = [(t.RRC_ERR_IO, 0)]
    native.refusals[("b", 2)] = [(SERVER, ErrorCode.NO_LEADER), (t.RRC_OK, 0)]
    native.refusals[("c", 3)] = [(t.RRC_ERR_IO, 0)]
    sub = client.subscribe("t", "n")

    # The second pass, after a wait, finds b.
    expected = [("a", 1), ("b", 2), ("c", 3), ("a", 1), ("b", 2)]
    assert [o.node for o in native.consumer_opens] == expected
    assert sub.peer == client.nodes[1]


def test_open_gives_up_within_the_timeout(client: Client, native: FakeNative) -> None:
    for node in (("a", 1), ("b", 2), ("c", 3)):
        native.refusals[node] = [(SERVER, ErrorCode.BUSY)]

    with pytest.raises(ServerError) as caught:
        client.subscribe("t", "n")

    assert caught.value.code is ErrorCode.BUSY
    assert caught.value.retryable
    assert "a:1" in str(caught.value) and "c:3" in str(caught.value)
    assert len(native.consumer_opens) > 3


def test_open_with_every_node_down_is_not_repeated(client: Client, native: FakeNative) -> None:
    for node in (("a", 1), ("b", 2), ("c", 3)):
        native.refusals[node] = [(t.RRC_ERR_IO, 0)]

    with pytest.raises(ConnectionFailedError):
        client.subscribe("t", "n")

    assert len(native.consumer_opens) == 3


# Poll


def test_poll_returns_a_batch(client: Client, native: FakeNative, clock: Clock) -> None:
    native.next_answers = [
        (
            t.RRC_OK,
            0,
            [
                message(4, b"x", payload_tag=7, redelivered=True, txn_first=True),
                message(5, b"", txn_last=True),
            ],
        )
    ]
    sub = client.subscribe("t", "n")
    batch = sub.poll(5)

    assert batch is not None
    assert (batch.first_sequence, batch.last_sequence, len(batch)) == (4, 5, 2)
    first, second = batch

    assert first == IncomingMessage(
        sequence=4,
        commit_time=datetime(2023, 11, 14, 22, 13, 20, 4, tzinfo=timezone.utc),
        message_id=MessageId(bytes([5]) * 16),
        value=b"x",
        schema_version=7,
        redelivered=True,
        transaction_start=True,
        transaction_end=False,
    )
    assert second.value == b"" and second.transaction_end
    assert native.next_timeouts == [1000]


def test_poll_returns_none_when_nothing_comes(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    sub = client.subscribe("t", "n")

    assert sub.poll(2.5) is None
    # In steps of at most a second.
    assert native.next_timeouts == [1000, 1000, 500]
    assert clock.sleeps == []


def test_poll_zero_calls_once_without_waiting(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    sub = client.subscribe("t", "n")

    assert sub.poll(0) is None
    assert sub.poll(timedelta(0)) is None
    assert native.next_timeouts == [0, 0]


@pytest.mark.parametrize("timeout", [-1, True, "1", 2**32])
def test_poll_timeout_is_checked(client: Client, native: FakeNative, timeout: object) -> None:
    sub = client.subscribe("t", "n")

    with pytest.raises((TypeError, ValueError)):
        sub.poll(timeout)  # type: ignore[arg-type]

    assert native.next_timeouts == []


@pytest.mark.parametrize(
    "failure",
    [
        (t.RRC_ERR_IO, 0),
        (t.RRC_ERR_TIMEOUT, 0),
        (t.RRC_ERR_REDIRECTS, 0),
        (SERVER, ErrorCode.BUSY),
        (SERVER, ErrorCode.NO_LEADER),
        (SERVER, ErrorCode.STOPPING),
        (SERVER, ErrorCode.NOT_ACCEPTING),
    ],
)
def test_poll_waits_and_calls_again(
    client: Client, native: FakeNative, clock: Clock, failure: tuple[int, int]
) -> None:
    rc, code = failure
    native.next_answers = [(rc, code, []), (rc, code, []), (t.RRC_OK, 0, [message(1)])]
    sub = client.subscribe("t", "n")
    batch = sub.poll(10)

    assert batch is not None and batch.first_sequence == 1
    assert clock.sleeps == [0.1, 0.2]


def test_waits_grow_to_a_second(client: Client, native: FakeNative, clock: Clock) -> None:
    native.next_answers = [(t.RRC_ERR_IO, 0, [])] * 6
    native.next_answers.append((t.RRC_OK, 0, [message(1)]))
    sub = client.subscribe("t", "n")
    sub.poll(60)

    assert clock.sleeps == [0.1, 0.2, 0.4, 0.8, 1.0, 1.0]


def test_poll_raises_when_the_time_ends_disconnected(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.next_answers = [(t.RRC_ERR_IO, 0, [])] * 5
    sub = client.subscribe("t", "n")

    with pytest.raises(ConnectionFailedError) as caught:
        sub.poll(1.0)

    assert caught.value.retryable
    assert sum(clock.sleeps) < 1.0
    # The subscription stays usable.
    native.next_answers = [(t.RRC_OK, 0, [message(2)])]
    assert sub.poll(1.0) is not None


def test_poll_raises_a_later_refusal_when_the_time_ends(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.next_answers = [(SERVER, ErrorCode.BUSY, [])] * 10
    sub = client.subscribe("t", "n")

    with pytest.raises(ServerError) as caught:
        sub.poll(0.5)

    assert caught.value.code is ErrorCode.BUSY and caught.value.not_taken


@pytest.mark.parametrize(
    ("rc", "error"),
    [
        (t.RRC_ERR_TLS, TlsError),
        (t.RRC_ERR_PROTOCOL, ProtocolError),
        (t.RRC_ERR_NOMEM, MemoryError),
    ],
)
def test_poll_raises_other_failures_at_once(
    client: Client, native: FakeNative, clock: Clock, rc: int, error: type[Exception]
) -> None:
    native.next_answers = [(rc, 0, [])]
    sub = client.subscribe("t", "n")

    with pytest.raises(error):
        sub.poll(10)

    assert clock.sleeps == []


def test_an_ended_subscription_stays_ended(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    native.next_answers = [(t.RRC_ERR_ENDED, ErrorCode.TOPIC_DELETED, [])]
    sub = client.subscribe("t", "n")

    with pytest.raises(SubscriptionEndedError) as caught:
        sub.poll(10)

    assert caught.value.code is ErrorCode.TOPIC_DELETED

    with pytest.raises(SubscriptionEndedError) as again:
        sub.take()

    assert again.value.code is ErrorCode.TOPIC_DELETED
    assert len(native.next_timeouts) == 1


def test_take_waits_through_an_outage(client: Client, native: FakeNative, clock: Clock) -> None:
    native.next_answers = [(t.RRC_OK, 0, [])] * 3
    native.next_answers.extend([(t.RRC_ERR_IO, 0, [])] * 20)
    native.next_answers.append((t.RRC_OK, 0, [message(9)]))
    sub = client.subscribe("t", "n")

    assert sub.take().first_sequence == 9
    assert max(clock.sleeps) == 1.0


def test_iteration_ends_when_closed(client: Client, native: FakeNative, clock: Clock) -> None:
    native.next_answers = [(t.RRC_OK, 0, [message(1)]), (t.RRC_OK, 0, [message(2)])]
    sub = client.subscribe("t", "n")
    seen = []

    for batch in sub:
        seen.append(batch.first_sequence)

        if batch.first_sequence == 2:
            sub.close()

    assert seen == [1, 2]


def test_a_closed_subscription_refuses_polls(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    sub = client.subscribe("t", "n")
    sub.close()

    with pytest.raises(SubscriptionEndedError):
        sub.poll(1)

    with pytest.raises(SubscriptionEndedError):
        sub.ping()

    assert native.next_timeouts == []


# Acknowledgments


def _batch_of(client: Client, native: FakeNative, *sequences: int) -> tuple[Subscription, Batch]:
    native.next_answers = [(t.RRC_OK, 0, [message(s) for s in sequences])]
    sub = client.subscribe("t", "n")
    batch = sub.poll(1)
    assert batch is not None
    return sub, batch


def test_ack_and_ack_to(client: Client, native: FakeNative, clock: Clock) -> None:
    _, batch = _batch_of(client, native, 3, 4, 5)
    batch.ack()
    batch.ack_to(4)

    assert native.acks == [(3, 5, None), (3, 5, 4)]


@pytest.mark.parametrize(
    ("sequence", "error"), [(2, ValueError), (6, ValueError), (True, TypeError)]
)
def test_ack_to_outside_the_batch(
    client: Client, native: FakeNative, clock: Clock, sequence: int, error: type[Exception]
) -> None:
    _, batch = _batch_of(client, native, 3, 4, 5)

    with pytest.raises(error):
        batch.ack_to(sequence)

    assert native.acks == []


@pytest.mark.parametrize("rc", [t.RRC_ERR_IO, t.RRC_ERR_TIMEOUT])
def test_ack_is_quiet_on_a_lost_connection(
    client: Client, native: FakeNative, clock: Clock, rc: int
) -> None:
    _, batch = _batch_of(client, native, 1)
    native.ack_answers = [rc]
    batch.ack()

    assert len(native.acks) == 1


def test_ack_after_close_sends_nothing(client: Client, native: FakeNative, clock: Clock) -> None:
    sub, batch = _batch_of(client, native, 1)
    sub.close()
    batch.ack()

    assert native.acks == []


def test_ack_raises_when_the_subscription_ended(
    client: Client, native: FakeNative, clock: Clock
) -> None:
    sub, batch = _batch_of(client, native, 1)
    native.ack_answers = [t.RRC_ERR_ENDED]
    native.consumer_error = ErrorCode.DENIED

    with pytest.raises(SubscriptionEndedError) as caught:
        batch.ack()

    assert caught.value.code is ErrorCode.DENIED

    with pytest.raises(SubscriptionEndedError):
        sub.poll(1)


# The rest


def test_ping(client: Client, native: FakeNative) -> None:
    sub = client.subscribe("t", "n")
    sub.ping()
    native.ping_answers = [t.RRC_ERR_IO]
    sub.ping()

    assert native.pings == 2


def test_properties(client: Client, native: FakeNative) -> None:
    sub = client.subscribe("orders", "billing")
    native.reconnect_count = 3

    assert (sub.topic, sub.name, sub.reconnects) == ("orders", "billing", 3)
    assert str(sub.peer) == "a:1"
    assert repr(sub) == "Subscription('orders', 'billing')"


def test_close_twice(client: Client, native: FakeNative) -> None:
    sub = client.subscribe("t", "n")
    sub.close()
    sub.close()

    assert len(native.consumers_closed) == 1
    assert sub.closed and "closed" in repr(sub)


def test_context_manager_closes(client: Client, native: FakeNative) -> None:
    with client.subscribe("t", "n") as sub:
        pass

    assert sub.closed and native.consumers == {}


def test_a_forgotten_subscription_is_closed(client: Client, native: FakeNative) -> None:
    client.subscribe("t", "n")
    gc.collect()

    assert native.consumers == {} and len(native.consumers_closed) == 1


def test_the_subscription_outlives_its_client(client: Client, native: FakeNative) -> None:
    sub = client.subscribe("t", "n")
    client.close()

    assert sub.poll(0) is None


def test_open_timeout_with_no_time_left(native: FakeNative, tls: TlsConfig) -> None:
    with Client("a:1", tls, IDENTITY, timeout=0.5) as c:
        native.refusals[("a", 1)] = [(t.RRC_ERR_TIMEOUT, 0)]

        with pytest.raises(RequestTimeoutError):
            c.subscribe("t", "n")


def test_incoming_message_checks() -> None:
    good = {
        "sequence": 1,
        "commit_time": datetime.now(timezone.utc),
        "message_id": MessageId.random(),
        "value": b"",
        "schema_version": 0,
        "redelivered": False,
        "transaction_start": False,
        "transaction_end": False,
    }
    IncomingMessage(**good)  # type: ignore[arg-type]

    for change in (
        {"sequence": 0},
        {"commit_time": datetime.now()},
        {"message_id": b"x" * 16},
        {"value": "text"},
    ):
        with pytest.raises((TypeError, ValueError)):
            IncomingMessage(**{**good, **change})  # type: ignore[arg-type]
