"""The client: its connection to the servers, and publishing."""

from __future__ import annotations

import os
import threading
import time
import weakref
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, TypeVar

from . import _retry
from ._impl.admin import AdminImpl
from ._impl.cluster import ClusterImpl
from ._native import errors as native_errors
from ._native import library
from ._native import types as t
from .errors import ErrorCode, RequestTimeoutError, ServerError, TlsError
from .messaging import OutgoingMessage, PublishResult, Start, Subscription

if TYPE_CHECKING:
    from .admin import Admin
    from .cluster import Cluster

T = TypeVar("T")

_MAX_TIMEOUT_MS = 0xFFFFFFFF
# A refused hello takes nothing: connecting again is safe, to this node later or to another.
_HELLO_REFUSALS = frozenset({ErrorCode.STOPPING, ErrorCode.NOT_ACCEPTING})


def library_version() -> tuple[int, int]:
    """The (major, minor) version of the loaded librr_client. Loads it on the first call."""
    return library.load().version


@dataclass(frozen=True, slots=True)
class NodeAddress:
    """The address of a node: a host name or IP address, and the client port."""

    host: str
    port: int

    def __post_init__(self) -> None:
        if not isinstance(self.host, str) or not self.host:
            raise ValueError("a node address needs a host")

        if len(self.host.encode()) > t.RRC_NODE_HOST_MAX or "\0" in self.host:
            raise ValueError(f"not a host name or address: {self.host!r}")

        if isinstance(self.port, bool) or not isinstance(self.port, int):
            raise TypeError(f"port must be an int, not {type(self.port).__name__}")

        if not 1 <= self.port <= 65535:
            raise ValueError(f"port must be 1 to 65535, not {self.port}")

    @classmethod
    def parse(cls, text: str) -> NodeAddress:
        """An address from ``host:port``, or ``[ipv6]:port`` for an IPv6 address."""
        if text.startswith("["):
            host, sep, rest = text[1:].partition("]")

            if not sep or not rest.startswith(":"):
                raise ValueError(f"not host:port: {text!r} (an IPv6 address is [address]:port)")

            port_text = rest[1:]
        else:
            host, sep, port_text = text.rpartition(":")

            if not sep or ":" in host:
                raise ValueError(f"not host:port: {text!r} (an IPv6 address is [address]:port)")

        if not port_text.isdigit():
            raise ValueError(f"not host:port: {text!r}")

        return cls(host, int(port_text))

    def __str__(self) -> str:
        return f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"


@dataclass(frozen=True, slots=True, init=False)
class TlsConfig:
    """The client certificate, its key and the CA that signed the servers' certificates, as PEM
    files. The certificate's SPIFFE ID is the client's identity."""

    cert_file: str
    key_file: str
    ca_file: str

    def __init__(
        self,
        cert_file: str | os.PathLike[str],
        key_file: str | os.PathLike[str],
        ca_file: str | os.PathLike[str],
    ) -> None:
        object.__setattr__(self, "cert_file", os.fspath(cert_file))
        object.__setattr__(self, "key_file", os.fspath(key_file))
        object.__setattr__(self, "ca_file", os.fspath(ca_file))


@dataclass(frozen=True, slots=True)
class ServerLimits:
    """The limits of the server that the client is connected to."""

    max_message_bytes: int
    max_frame_bytes: int
    transaction_max_bytes: int
    transaction_max_messages: int
    transaction_timeout: timedelta


def _seconds(timeout: float | timedelta) -> float:
    seconds = timeout.total_seconds() if isinstance(timeout, timedelta) else float(timeout)

    if not 0 < seconds * 1000 <= _MAX_TIMEOUT_MS:
        raise ValueError(
            f"timeout must be positive and at most {_MAX_TIMEOUT_MS} ms, not {timeout}"
        )

    return seconds


def _millis(seconds: float) -> int:
    return max(1, min(int(seconds * 1000), _MAX_TIMEOUT_MS))


def _check_server_identity(server_identity: str) -> None:
    if not isinstance(server_identity, str):
        raise TypeError("server_identity must be a str")

    if not server_identity or server_identity == "*":
        raise ValueError(
            "server_identity must be a SPIFFE ID or a prefix that ends in '*', such as "
            "'spiffe://example.org/node/*'"
        )

    if "*" in server_identity[:-1] or "\0" in server_identity:
        raise ValueError(f"'*' may only end the server identity: {server_identity!r}")


def _check_topic(topic: str) -> bytes:
    if not isinstance(topic, str):
        raise TypeError(f"topic must be a str, not {type(topic).__name__}")

    raw = topic.encode("utf-8")

    if not 0 < len(raw) <= t.RRC_TOPIC_NAME_MAX or b"\0" in raw:
        raise ValueError(f"a topic name has 1 to {t.RRC_TOPIC_NAME_MAX} bytes: {topic!r}")

    return raw


_STARTS = {
    Start.RESUME: t.RRC_START_RESUME,
    Start.EARLIEST: t.RRC_START_EARLIEST,
    Start.LATEST: t.RRC_START_LATEST,
}


def _check_name(name: str) -> bytes:
    if not isinstance(name, str):
        raise TypeError(f"a subscription name must be a str, not {type(name).__name__}")

    raw = name.encode("utf-8")

    if not 0 < len(raw) <= t.RRC_SUB_NAME_MAX or b"\0" in raw:
        raise ValueError(f"a subscription name has 1 to {t.RRC_SUB_NAME_MAX} bytes: {name!r}")

    return raw


def _check_count(what: str, value: int | None, most: int) -> int:
    """value, or 0 (the server default) for None."""
    if value is None:
        return 0

    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int or None, not {type(value).__name__}")

    if not 1 <= value <= most:
        raise ValueError(f"{what} must be 1 to {most}, not {value}")

    return value


def _keepalive_ms(keepalive: float | timedelta | None) -> int:
    """The keepalive in milliseconds, or 0 (the library's 30 s) for None."""
    if keepalive is None:
        return 0

    if isinstance(keepalive, bool) or not isinstance(keepalive, (int, float, timedelta)):
        raise TypeError(f"keepalive must be seconds or a timedelta, not {type(keepalive).__name__}")

    seconds = keepalive.total_seconds() if isinstance(keepalive, timedelta) else float(keepalive)
    ms = round(seconds * 1000)

    if not t.RRC_CONSUMER_KEEPALIVE_MIN_MS <= ms <= t.RRC_CONSUMER_KEEPALIVE_MAX_MS:
        raise ValueError(f"keepalive must be 0.1 to 3600 s, not {keepalive}")

    return ms


class _Handle:
    """The connection handle, closed by the finalizer of a client that was not closed."""

    def __init__(self, native: library.Native) -> None:
        self.native = native
        self.conn: int | None = None

    def close(self) -> None:
        conn, self.conn = self.conn, None

        if conn is not None:
            self.native.close(conn)


class Client:
    """A client of Ratchet Relay. Thread-safe: requests from several threads take turns on the
    client's connection. For requests in parallel, open more clients.

    It connects before it returns, trying the nodes in the order given. Any node can answer: a
    request that another node must serve follows the server's redirect.

    Args:
        nodes: one or more addresses, as ``"host:port"``, ``"[ipv6]:port"`` or NodeAddress.
        tls: the client certificate, its key and the CA of the servers.
        server_identity: the SPIFFE ID every node must present, or a prefix that ends in ``*``,
            such as ``"spiffe://example.org/node/*"``. A certificate that only chains to the CA may
            belong to another client, so the identity is required.
        timeout: the time limit of a request in seconds, or as a timedelta: its connect, its
            reads and writes, and its retries all fit in it.
        max_redirects: how many redirects one request follows, at least 1.
        retry: try a request again while the server answers that it did not take it (BUSY,
            NO_LEADER, STOPPING), within the timeout.
    """

    def __init__(
        self,
        nodes: str | NodeAddress | Iterable[str | NodeAddress],
        tls: TlsConfig,
        server_identity: str,
        *,
        timeout: float | timedelta = 10.0,
        max_redirects: int = 5,
        retry: bool = True,
    ) -> None:
        self._nodes = self._parse_nodes(nodes)

        if not isinstance(tls, TlsConfig):
            raise TypeError(f"tls must be a TlsConfig, not {type(tls).__name__}")

        _check_server_identity(server_identity)
        self._timeout = _seconds(timeout)

        if isinstance(max_redirects, bool) or not isinstance(max_redirects, int):
            raise TypeError("max_redirects must be an int")

        if not 1 <= max_redirects <= _MAX_TIMEOUT_MS:
            raise ValueError(f"max_redirects must be at least 1, not {max_redirects}")

        for what, path in (
            ("client certificate", tls.cert_file),
            ("client key", tls.key_file),
            ("CA certificate", tls.ca_file),
        ):
            if not os.access(path, os.R_OK):
                raise TlsError(f"cannot read the {what} {path}")

        self._tls = tls
        self._server_identity = server_identity
        self._max_redirects = max_redirects
        self._retry = retry
        self._native = library.load()
        self._lock = threading.Lock()
        self._handle = _Handle(self._native)
        self._finalizer = weakref.finalize(self, self._handle.close)
        self._closed = False
        # The node of the configured list to try first, and the node to reconnect to first.
        self._first = 0
        self._resume: NodeAddress | None = None
        self._avoid: NodeAddress | None = None

        def connect(left: float) -> None:
            with self._lock:
                self._connect(left)

        _retry.call(connect, limit=self._timeout, retry=retry)

    @staticmethod
    def _parse_nodes(
        nodes: str | NodeAddress | Iterable[str | NodeAddress],
    ) -> tuple[NodeAddress, ...]:
        items: Sequence[str | NodeAddress] = (
            [nodes] if isinstance(nodes, (str, NodeAddress)) else list(nodes)
        )
        parsed: list[NodeAddress] = []

        for item in items:
            node = NodeAddress.parse(item) if isinstance(item, str) else item

            if not isinstance(node, NodeAddress):
                raise TypeError(f"a node is 'host:port' or a NodeAddress, not {node!r}")

            if node not in parsed:
                parsed.append(node)

        if not parsed:
            raise ValueError("a client needs at least one node")

        return tuple(parsed)

    def __enter__(self) -> Client:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        nodes = ", ".join(str(n) for n in self._nodes)
        return f"Client([{nodes}]{', closed' if self._closed else ''})"

    def close(self) -> None:
        """Close the connection. A closed client refuses requests. Safe to call twice."""
        with self._lock:
            self._closed = True
            self._finalizer()

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def nodes(self) -> tuple[NodeAddress, ...]:
        """The nodes given to the client, in the order they are tried."""
        return self._nodes

    @property
    def server_limits(self) -> ServerLimits:
        """The limits of the server, as the node of the connection sent them in its hello."""

        def read(conn: int) -> tuple[int, ServerLimits]:
            info = self._native.server_info(conn)
            return t.RRC_OK, ServerLimits(
                max_message_bytes=int(info.max_message_bytes),
                max_frame_bytes=int(info.max_frame_bytes),
                transaction_max_bytes=int(info.txn_max_bytes),
                transaction_max_messages=int(info.txn_max_messages),
                transaction_timeout=timedelta(milliseconds=int(info.txn_timeout_ms)),
            )

        return self._request(read, "server limits")

    @property
    def admin(self) -> Admin:
        """The admin services: ``client.admin.topics``. They use this client's connection."""
        return AdminImpl(self)

    @property
    def cluster(self) -> Cluster:
        """The cluster: ``client.cluster.nodes.list()``. It uses this client's connection, except
        where a call names a node."""
        return ClusterImpl(self)

    @property
    def peer(self) -> NodeAddress:
        """The node that the connection is on now. It changes when a request follows a redirect."""

        def read(conn: int) -> tuple[int, NodeAddress]:
            return t.RRC_OK, self._peer(conn)

        return self._request(read, "peer")

    def send(self, topic: str, message: OutgoingMessage) -> PublishResult:
        """Publish one message outside a transaction, and wait until it is committed.

        Needs publish on the topic. A message whose id the topic already holds is not stored again:
        the result is PublishResult.DUPLICATE. After a timeout or a lost connection the outcome is
        unknown: send the same message again, with the same id, to find out.
        """
        raw_topic = _check_topic(topic)

        if not isinstance(message, OutgoingMessage):
            raise TypeError(f"message must be a OutgoingMessage, not {type(message).__name__}")

        def publish(conn: int) -> tuple[int, PublishResult]:
            rc, result = self._native.publish(conn, raw_topic, message.id.bytes, message.value)
            duplicate = result == t.RRC_PUBLISH_CONFLICT
            return rc, PublishResult.DUPLICATE if duplicate else PublishResult.PUBLISHED

        return self._request(publish, f"send to {topic}")

    def subscribe(
        self,
        topic: str,
        name: str,
        *,
        start: Start = Start.RESUME,
        batch_max_messages: int | None = None,
        batch_max_bytes: int | None = None,
        keepalive: float | timedelta | None = None,
    ) -> Subscription:
        """Subscribe to a topic under a subscription name, on a connection of its own.

        Needs consume on the topic. The server keeps, per name, how far the messages were
        acknowledged: a subscription that opens the name again starts after that point, and start
        applies only to a name with no usable place. It tries the client's nodes in order, and
        passes the others to librr_client for its reconnects. A node that cannot serve now (BUSY,
        NO_LEADER, STOPPING, NOT_ACCEPTING) or cannot be reached moves it to the next one, and
        passes repeat within the client's timeout. Any other refusal raises ServerError, for
        example DENIED, UNKNOWN_TOPIC, or CURSOR_BEHIND_RETENTION with Start.RESUME.

        Args:
            batch_max_messages: the most messages of a batch (1 to 4096), None for the server's.
            batch_max_bytes: the most bytes of a batch, None for the server's; the server cuts it to
                its maximum.
            keepalive: after this long (seconds or a timedelta, 0.1 to 3600) with nothing from the
                server, a poll sends a PING, and after three times as long the connection is dead
                and reconnects. None for 30 s.
        """
        raw_topic = _check_topic(topic)
        raw_name = _check_name(name)

        if not isinstance(start, Start):
            raise TypeError(f"start must be a Start, not {type(start).__name__}")

        copts = t.ConsumerOptions(
            batch_max_messages=_check_count(
                "batch_max_messages", batch_max_messages, t.RRC_BATCH_MESSAGES_MAX
            ),
            batch_max_bytes=_check_count("batch_max_bytes", batch_max_bytes, _MAX_TIMEOUT_MS),
            start=_STARTS[start],
            keepalive_ms=_keepalive_ms(keepalive),
        )

        if self._closed:
            raise RuntimeError("the client is closed")

        from ._impl.subscription import Consumer

        return Subscription(Consumer(self, topic, raw_topic, name, raw_name, copts))

    def _request(self, call: Callable[[int], tuple[int, T]], what: str) -> T:
        def attempt(left: float) -> T:
            with self._lock:
                return self._attempt(call, what, left)

        return _retry.call(attempt, limit=self._timeout, retry=self._retry)

    def _attempt(self, call: Callable[[int], tuple[int, T]], what: str, left: float) -> T:
        if self._closed:
            raise RuntimeError("the client is closed")

        deadline = time.monotonic() + left

        if self._handle.conn is None:
            self._connect(left)

        conn = self._handle.conn
        assert conn is not None
        rc = self._native.set_timeout(conn, _millis(deadline - time.monotonic()))

        if rc == t.RRC_OK:
            rc, value = call(conn)

            if rc == t.RRC_OK:
                return value

        error, server_error, peer = self._call_error(conn, rc, what)

        if rc in native_errors.BREAKS_CONNECTION:
            self._drop(resume=peer, avoid=None)
        elif server_error in (ErrorCode.STOPPING, ErrorCode.NO_LEADER):
            # The node stops, or it lost its cluster group: ask another node next.
            self._drop(resume=None, avoid=peer)

        raise error

    def _request_on(
        self,
        node: str | NodeAddress,
        call: Callable[[int], tuple[int, T]],
        what: str,
        *,
        retry: bool = True,
    ) -> T:
        """A request on a connection of its own to that node, closed after it: no failover, and the
        client's own connection stays where it is. retry=False: a not-taken refusal raises at once
        even when the client retries."""
        target = NodeAddress.parse(node) if isinstance(node, str) else node

        if not isinstance(target, NodeAddress):
            raise TypeError(f"a node is 'host:port' or a NodeAddress, not {node!r}")

        def attempt(left: float) -> T:
            if self._closed:
                raise RuntimeError("the client is closed")

            deadline = time.monotonic() + left
            rc, server_error, conn = self._native.connect(self._options(target, _millis(left)))

            if rc != t.RRC_OK or conn is None:
                raise self._connect_error(target, rc, server_error)

            try:
                rc = self._native.set_timeout(conn, _millis(deadline - time.monotonic()))

                if rc == t.RRC_OK:
                    rc, value = call(conn)

                    if rc == t.RRC_OK:
                        return value

                raise self._call_error(conn, rc, what)[0]
            finally:
                self._native.close(conn)

        return _retry.call(attempt, limit=self._timeout, retry=self._retry and retry)

    def _call_error(self, conn: int, rc: int, what: str) -> tuple[BaseException, int, NodeAddress]:
        """The exception for a failed call on conn, its server error code and the node."""
        server_error = (
            self._native.last_server_error(conn)
            if rc in (t.RRC_ERR_SERVER, t.RRC_ERR_ENDED)
            else t.RRC_SRV_NONE
        )
        peer = self._peer(conn)
        error = native_errors.from_status(
            rc,
            self._native.strerror(rc),
            context=f"{what} on {peer}",
            server_error=server_error,
            server_text=self._native.server_strerror(server_error),
            not_taken=self._native.not_taken(rc, server_error),
            rejection=self._native.last_rejection(conn) if rc == t.RRC_ERR_REJECTED else None,
        )
        return error, server_error, peer

    def _connect_error(self, node: NodeAddress, rc: int, server_error: int) -> BaseException:
        return native_errors.from_status(
            rc,
            self._native.strerror(rc),
            context=f"connect to {node}",
            server_error=server_error,
            server_text=self._native.server_strerror(server_error),
            not_taken=self._native.not_taken(rc, server_error),
        )

    def _options(self, node: NodeAddress, timeout_ms: int) -> t.Options:
        return t.Options(
            host=node.host.encode(),
            port=node.port,
            cert_file=os.fsencode(self._tls.cert_file),
            key_file=os.fsencode(self._tls.key_file),
            ca_file=os.fsencode(self._tls.ca_file),
            server_id=self._server_identity.encode(),
            timeout_ms=timeout_ms,
            max_redirects=self._max_redirects,
        )

    def _peer(self, conn: int) -> NodeAddress:
        host, port = self._native.peer(conn)
        return NodeAddress(host, port)

    def _drop(self, *, resume: NodeAddress | None, avoid: NodeAddress | None) -> None:
        self._handle.close()
        self._resume = resume
        self._avoid = avoid

    def _order(self) -> list[NodeAddress]:
        rotated = self._nodes[self._first :] + self._nodes[: self._first]
        order = [self._resume] if self._resume is not None else []
        order.extend(n for n in rotated if n not in order)
        kept = [n for n in order if n != self._avoid]
        return kept or order

    def _connect(self, left: float) -> None:
        """One pass over the nodes. Raises the last failure, naming every node tried."""
        deadline = time.monotonic() + left
        failures: list[tuple[NodeAddress, BaseException]] = []

        for node in self._order():
            remaining = deadline - time.monotonic()

            if remaining <= 0:
                break

            rc, server_error, conn = self._native.connect(self._options(node, _millis(remaining)))

            if rc == t.RRC_OK and conn is not None:
                self._handle.conn = conn
                self._resume = None
                self._avoid = None

                if node in self._nodes:
                    self._first = self._nodes.index(node)

                return

            failures.append((node, self._connect_error(node, rc, server_error)))

        if not failures:
            raise RequestTimeoutError(f"no node could be reached within {left:g} s")

        last = failures[-1][1]

        if len(failures) > 1:
            last.args = ("no node could be reached: " + "; ".join(str(e) for _, e in failures),)

        if isinstance(last, ServerError) and all(
            isinstance(e, ServerError) and e.code in _HELLO_REFUSALS for _, e in failures
        ):
            last._not_taken = True

        raise last
