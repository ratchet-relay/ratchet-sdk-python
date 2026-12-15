"""The retry loop, on a fake clock."""

from __future__ import annotations

import pytest

from ratchetrelay import _retry
from ratchetrelay.errors import ConnectionFailedError, ErrorCode, RequestTimeoutError, ServerError


class FakeTime:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def _busy() -> ServerError:
    return ServerError("busy", ErrorCode.BUSY, not_taken=True)


def _run(attempt, limit: float = 10.0, retry: bool = True, jitter: float = 0.0):  # type: ignore[no-untyped-def]
    fake = FakeTime()
    result = _retry.call(
        attempt,
        limit=limit,
        retry=retry,
        clock=fake.clock,
        sleep=fake.sleep,
        jitter=lambda: jitter,
    )
    return result, fake


def test_returns_the_first_answer() -> None:
    lefts: list[float] = []

    def attempt(left: float) -> str:
        lefts.append(left)
        return "done"

    result, fake = _run(attempt, limit=5.0)
    assert result == "done"
    assert lefts == [5.0]
    assert fake.sleeps == []


def test_waits_double_up_to_one_second() -> None:
    failures = 7

    def attempt(left: float) -> str:
        nonlocal failures

        if failures:
            failures -= 1
            raise _busy()

        return "done"

    result, fake = _run(attempt)
    assert result == "done"
    assert fake.sleeps == pytest.approx([0.1, 0.2, 0.4, 0.8, 1.0, 1.0, 1.0])


def test_adds_up_to_a_quarter_at_random() -> None:
    failures = 2

    def attempt(left: float) -> str:
        nonlocal failures

        if failures:
            failures -= 1
            raise _busy()

        return "done"

    _, fake = _run(attempt, jitter=1.0)
    assert fake.sleeps == pytest.approx([0.125, 0.25])


def test_each_try_gets_the_time_left() -> None:
    lefts: list[float] = []

    def attempt(left: float) -> str:
        lefts.append(left)

        if len(lefts) < 3:
            raise _busy()

        return "done"

    _run(attempt, limit=2.0)
    assert lefts == pytest.approx([2.0, 1.9, 1.7])


def test_raises_the_refusal_when_the_wait_would_pass_the_limit() -> None:
    tries = 0

    def attempt(left: float) -> str:
        nonlocal tries
        tries += 1
        raise _busy()

    with pytest.raises(ServerError) as caught:
        _run(attempt, limit=0.75)

    assert caught.value.code == ErrorCode.BUSY
    # Waits of 0.1, 0.2 and 0.4 fit in 0.75 s; the next one does not.
    assert tries == 4


def test_does_not_retry_when_retry_is_off() -> None:
    tries = 0

    def attempt(left: float) -> str:
        nonlocal tries
        tries += 1
        raise _busy()

    with pytest.raises(ServerError):
        _run(attempt, retry=False)

    assert tries == 1


@pytest.mark.parametrize(
    "error",
    [
        ServerError("denied", ErrorCode.DENIED),
        ServerError("no leader, but taken", ErrorCode.NO_LEADER, not_taken=False),
        ConnectionFailedError("lost"),
        RequestTimeoutError("timeout"),
    ],
)
def test_does_not_retry_what_may_have_been_taken(error: Exception) -> None:
    tries = 0

    def attempt(left: float) -> str:
        nonlocal tries
        tries += 1
        raise error

    with pytest.raises(type(error)):
        _run(attempt)

    assert tries == 1


def test_other_exceptions_pass_through() -> None:
    def attempt(left: float) -> str:
        raise KeyError("x")

    with pytest.raises(KeyError):
        _run(attempt)


def test_no_time_left_is_a_timeout() -> None:
    def attempt(left: float) -> str:
        raise AssertionError("not called")

    with pytest.raises(RequestTimeoutError):
        _run(attempt, limit=0.0)
