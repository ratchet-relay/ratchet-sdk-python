"""Subscriptions over the rrc_consumer_* calls.

librr_client reconnects a consumer by itself inside rrc_consumer_next: one round over the node that
served last, the node it was opened on and the other nodes, with no sleep. This module only waits
between calls, with the retry policy of the client, and never opens a consumer again.
"""

from __future__ import annotations

import random
import threading
import time
import weakref
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from .. import _retry
from .._native import errors as native_errors
from .._native import types as t
from ..client import NodeAddress, _millis
from ..errors import (
    ErrorCode,
    RatchetError,
    RequestTimeoutError,
    ServerError,
    SubscriptionEndedError,
)
from ..messaging import Batch, IncomingMessage, MessageId, Seek

if TYPE_CHECKING:
    from .._native.library import MessageCopy, Native
    from ..client import Client

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# The longest that one call of rrc_consumer_next waits, so that close() from another thread and
# Ctrl-C take effect soon.
_STEP = 1.0
_MAX_SECONDS = 0xFFFF_FFFF / 1000
# Refusals after which the subscription may be served later or by another node.
_LATER = frozenset(
    {ErrorCode.BUSY, ErrorCode.NO_LEADER, ErrorCode.STOPPING, ErrorCode.NOT_ACCEPTING}
)
# Failures that leave the consumer closed: the next rrc_consumer_next reconnects. Calling it again
# repeats nothing, since the messages that were not acknowledged come again.
_LOST = frozenset({t.RRC_ERR_IO, t.RRC_ERR_TIMEOUT, t.RRC_ERR_REDIRECTS})
_SEEK_KINDS = {
    "sequence": t.RRC_SEEK_SEQUENCE,
    "earliest": t.RRC_SEEK_EARLIEST,
    "latest": t.RRC_SEEK_LATEST,
    "time": t.RRC_SEEK_TIME,
}
# A seek right after an open or a reconnect is refused with BAD_REQUEST until the server has made
# the new consumer the active one of its name: a few milliseconds on one node. Until the consumer
# shows that it is active (a batch or a seek taken), such a refusal is tried again for this long,
# as the PHP extension does. Its waits are shorter than the retry policy's.
_SEEK_SETTLE = 1.0
_SETTLE_FIRST_WAIT = 0.005
_SETTLE_MAX_WAIT = 0.1
# The time a seek gives rrc_consumer_next to reconnect. A round tries only its first node once its
# time is up, so 0 would never move past the node that served last; a batch that comes is dropped.
_RECONNECT_STEP = 0.1

# The tests replace these.
_clock = time.monotonic
_sleep = time.sleep
_jitter = random.random


def poll_seconds(timeout: float | timedelta) -> float:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float, timedelta)):
        raise TypeError(f"timeout must be seconds or a timedelta, not {type(timeout).__name__}")

    seconds = timeout.total_seconds() if isinstance(timeout, timedelta) else float(timeout)

    if not 0 <= seconds <= _MAX_SECONDS:
        raise ValueError(f"timeout must be 0 to {_MAX_SECONDS:g} s, not {timeout}")

    return seconds


def _later(error: RatchetError) -> bool:
    return isinstance(error, ServerError) and error.code in _LATER


def incoming(m: MessageCopy) -> IncomingMessage:
    return IncomingMessage(
        sequence=m.sequence,
        commit_time=_EPOCH + timedelta(microseconds=m.commit_time_us),
        message_id=MessageId(m.message_id),
        value=m.value,
        schema_version=m.payload_tag,
        redelivered=m.redelivered,
        transaction_start=m.txn_first,
        transaction_end=m.txn_last,
    )


class _Handle:
    """The consumer handle, closed by the finalizer of a subscription that was not closed."""

    def __init__(self, native: Native) -> None:
        self.native = native
        self.consumer: int | None = None

    def close(self) -> None:
        consumer, self.consumer = self.consumer, None

        if consumer is not None:
            self.native.consumer_close(consumer)


class Consumer:
    """The state behind a Subscription. One lock, held for one call into librr_client and never
    during a wait."""

    def __init__(
        self,
        client: Client,
        topic: str,
        raw_topic: bytes,
        name: str,
        raw_name: bytes,
        copts: t.ConsumerOptions,
    ) -> None:
        self.topic = topic
        self.name = name
        self._native = client._native
        self._lock = threading.Lock()
        self._handle = _Handle(self._native)
        self._finalizer = weakref.finalize(self, self._handle.close)
        self._closed = False
        self._ended: SubscriptionEndedError | None = None
        self._timeout = client._timeout
        # rrc_consumer_reconnects when last read, when the consumer was opened or last
        # reconnected, and whether it has shown since that it is the active consumer of its name.
        self._reconnects = 0
        self._opened_at = 0.0
        self._active = False
        self._open(client, raw_topic, raw_name, copts)
        self._opened_at = _clock()

    @property
    def closed(self) -> bool:
        return self._closed

    def _open(
        self, client: Client, raw_topic: bytes, raw_name: bytes, copts: t.ConsumerOptions
    ) -> None:
        """A pass over the client's nodes, each with the others as the nodes of a reconnect, in
        the retry policy of the client."""
        nodes = client.nodes
        # Also the bound of each try of a later reconnect, so the client's timeout, not the time
        # left of this open.
        timeout_ms = _millis(client._timeout)

        def attempt(left: float) -> None:
            deadline = _clock() + left
            failures: list[tuple[NodeAddress, RatchetError]] = []

            for node in nodes:
                if _clock() >= deadline:
                    break

                others = [n for n in nodes if n != node][: t.RRC_CONSUMER_NODES_MAX]
                array = (t.FoundNode * len(others))(
                    *(t.FoundNode(port=n.port, host=n.host.encode()) for n in others)
                )
                copts.nodes = array if others else None
                copts.node_count = len(others)
                rc, server_error, consumer = self._native.consumer_open(
                    client._options(node, timeout_ms), raw_topic, raw_name, copts
                )

                if rc == t.RRC_OK and consumer is not None:
                    self._handle.consumer = consumer
                    return

                error = self._error(rc, server_error, f"subscribe to {self.topic} on {node}")

                if not (rc in _LOST or (isinstance(error, RatchetError) and _later(error))):
                    raise error

                assert isinstance(error, RatchetError)
                failures.append((node, error))

            if not failures:
                raise RequestTimeoutError(f"no node could be reached within {left:g} s")

            # A node that answers "later" is worth another pass, even when the others are down.
            later = [e for _, e in failures if _later(e)]
            chosen = later[-1] if later else failures[-1][1]

            if len(failures) > 1:
                chosen.args = (
                    f"subscribe to {self.topic}: no node could serve it: "
                    + "; ".join(str(e) for _, e in failures),
                )

            if isinstance(chosen, ServerError) and later:
                chosen._not_taken = True

            raise chosen

        _retry.call(attempt, limit=client._timeout, retry=client._retry)

    def _error(self, rc: int, server_error: int, context: str) -> BaseException:
        return native_errors.from_status(
            rc,
            self._native.strerror(rc),
            context=context,
            server_error=server_error,
            server_text=self._native.server_strerror(server_error),
            not_taken=self._native.not_taken(rc, server_error),
        )

    def _call_error(self, consumer: int, rc: int, what: str) -> BaseException:
        """The exception for a failed consumer call. RRC_ERR_ENDED ends the subscription."""
        server_error = (
            self._native.consumer_server_error(consumer)
            if rc in (t.RRC_ERR_SERVER, t.RRC_ERR_ENDED)
            else t.RRC_SRV_NONE
        )
        host, port = self._native.consumer_peer(consumer)
        where = f" on {NodeAddress(host, port)}" if host and port else ""
        error = self._error(rc, server_error, f"{what} of {self.topic} as {self.name}{where}")

        if isinstance(error, SubscriptionEndedError):
            self._ended = error

        return error

    def _note_reconnects(self, consumer: int) -> None:
        """After rrc_consumer_next: a reconnect inside it made a new consumer on the server, which
        is not the active one until it shows it."""
        reconnects = self._native.consumer_reconnects(consumer)

        if reconnects != self._reconnects:
            self._reconnects = reconnects
            self._opened_at = _clock()
            self._active = False

    def _usable(self) -> int:
        """The consumer handle, or raises when the subscription is closed or ended."""
        if self._closed:
            raise SubscriptionEndedError(f"the subscription {self.name} is closed")

        if self._ended is not None:
            raise SubscriptionEndedError(str(self._ended), self._ended.code)

        assert self._handle.consumer is not None
        return self._handle.consumer

    def poll(self, timeout: float | timedelta) -> Batch | None:
        return self._wait(_clock() + poll_seconds(timeout), stop_when_closed=False)

    def take(self, *, stop_when_closed: bool) -> Batch | None:
        return self._wait(None, stop_when_closed=stop_when_closed)

    def _wait(self, deadline: float | None, *, stop_when_closed: bool) -> Batch | None:
        """Call rrc_consumer_next until a batch comes or the deadline (None: no deadline) passes.
        After a lost connection or a "later" refusal it waits and calls again; when the deadline
        comes first it raises that error."""
        wait = _retry.FIRST_WAIT

        while True:
            step = _STEP if deadline is None else max(0.0, min(_STEP, deadline - _clock()))

            with self._lock:
                if self._closed and stop_when_closed:
                    return None

                consumer = self._usable()
                rc, c, copies = self._native.consumer_next(consumer, int(step * 1000))
                self._note_reconnects(consumer)
                self._active = self._active or bool(copies)
                error = None if rc == t.RRC_OK else self._call_error(consumer, rc, "poll")

            if error is None:
                if copies:
                    return Batch(self, c, tuple(incoming(m) for m in copies))

                wait = _retry.FIRST_WAIT

                if deadline is not None and _clock() >= deadline:
                    return None

                continue

            if not (rc in _LOST or (isinstance(error, RatchetError) and _later(error))):
                raise error

            pause = wait * (1 + _retry.JITTER * _jitter())

            if deadline is not None and _clock() + pause >= deadline:
                raise error

            _sleep(pause)
            wait = min(wait * 2, _retry.MAX_WAIT)

    def seek(self, position: Seek) -> int:
        """rrc_consumer_seek, within the client's timeout: after BUSY or NO_LEADER it waits and
        seeks again (it sets an absolute place, so that is safe); after a lost connection it
        reconnects through rrc_consumer_next first; BAD_REQUEST while the consumer settles."""
        kind = _SEEK_KINDS[position._kind]
        deadline = _clock() + self._timeout
        wait = _retry.FIRST_WAIT
        settle_wait = _SETTLE_FIRST_WAIT
        reconnect = False

        while True:
            settling = False
            dialed = reconnect

            with self._lock:
                consumer = self._usable()

                if dialed:
                    step = max(0.0, min(_RECONNECT_STEP, deadline - _clock()))
                    rc, _, copies = self._native.consumer_next(consumer, int(step * 1000))
                    self._note_reconnects(consumer)
                    # The batch is dropped: the seek moves past it, and it is not acknowledged.
                    self._active = self._active or bool(copies)
                    error = None if rc == t.RRC_OK else self._call_error(consumer, rc, "seek")
                    reconnect = error is not None

                    if error is not None and not (
                        rc in _LOST or (isinstance(error, RatchetError) and _later(error))
                    ):
                        raise error
                else:
                    rc, cursor = self._native.consumer_seek(consumer, kind, position._value)

                    if rc == t.RRC_OK:
                        self._active = True
                        return cursor

                    error = self._call_error(consumer, rc, "seek")
                    settling = (
                        isinstance(error, ServerError)
                        and error.code == ErrorCode.BAD_REQUEST
                        and not self._active
                        and _clock() < self._opened_at + _SEEK_SETTLE
                    )
                    # STOPPING and NOT_ACCEPTING close the connection; IO: it was closed.
                    reconnect = rc in (t.RRC_ERR_IO, t.RRC_ERR_REDIRECTS) or (
                        isinstance(error, ServerError)
                        and error.code in (ErrorCode.STOPPING, ErrorCode.NOT_ACCEPTING)
                    )

            # A connection the seek found closed is dialed at once; a failed dial waits.
            if error is None or (reconnect and not dialed):
                continue

            if settling:
                pause = max(0.0, min(settle_wait, self._opened_at + _SEEK_SETTLE - _clock()))
                settle_wait = min(settle_wait * 2, _SETTLE_MAX_WAIT)
            elif reconnect or (isinstance(error, RatchetError) and _later(error)):
                pause = wait * (1 + _retry.JITTER * _jitter())
                wait = min(wait * 2, _retry.MAX_WAIT)
            else:
                # A timeout: the place is not known. Any other refusal is for the caller.
                raise error

            if _clock() + pause >= deadline:
                raise error

            _sleep(pause)

    def ack(self, c: t.Batch, sequence: int | None) -> None:
        with self._lock:
            if self._closed:
                return

            consumer = self._usable()
            rc = self._native.consumer_ack(consumer, c, sequence)

            # A lost connection: the next poll reconnects, and the messages come again.
            if rc == t.RRC_OK or rc in _LOST:
                return

            raise self._call_error(consumer, rc, "ack")

    def ping(self) -> None:
        with self._lock:
            consumer = self._usable()
            rc = self._native.consumer_ping(consumer)

            if rc == t.RRC_OK or rc in _LOST:
                return

            raise self._call_error(consumer, rc, "ping")

    def reconnects(self) -> int:
        with self._lock:
            return self._native.consumer_reconnects(self._usable())

    def peer(self) -> NodeAddress:
        with self._lock:
            host, port = self._native.consumer_peer(self._usable())
            return NodeAddress(host, port)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._finalizer()
