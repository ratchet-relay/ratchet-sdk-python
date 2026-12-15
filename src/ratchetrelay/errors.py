"""The errors of the SDK. Each one is a RatchetError.

``retryable`` says whether the same request may succeed when it is tried again, as in the Java SDK.
``not_taken`` says that the server did not take the request, so sending it again cannot apply it
twice: the client retries those by itself (see ``Client(retry=...)``).
"""

from __future__ import annotations

import enum


class ErrorCode(enum.IntEnum):
    """The code of a server refusal: the RRC_SRV_* codes of librr_client."""

    BAD_REQUEST = 1
    DENIED = 2
    TOPIC_EXISTS = 3
    NO_LEADER = 4
    TOO_MANY_CONNECTIONS = 5
    BUSY = 6
    INTERNAL = 7
    ACL_VERSION = 8
    NOT_FOUND = 9
    LIMIT = 10
    UNKNOWN_TOPIC = 11
    MESSAGE_TOO_LARGE = 12
    TXN_TOO_LARGE = 13
    TXN_ABORTED = 14
    TXN_UNKNOWN = 15
    TXN_COMMITTED = 16
    UNKNOWN_SUBSCRIPTION = 17
    CURSOR_BEHIND_RETENTION = 18
    TOPIC_DELETED = 19
    TOPIC_VERSION = 20
    CONFIRM_REQUIRED = 21
    CONFLICT = 22
    EXT_MISSING = 23
    EXT_UNKNOWN_OP = 24
    EXT_FAILED = 25
    NOT_ACCEPTING = 26
    MEMBER_EXISTS = 27
    NOT_MEMBER = 28
    NOT_CAUGHT_UP = 29
    MEMBER_IS_LEADER = 30
    MEMBER_ID_CONFLICT = 31
    FORMING = 32
    NOT_FORMING = 33
    SELF_NOT_IN_LIST = 34
    FOUND_MISMATCH = 35
    MIN_VOTERS_FLOOR = 36
    MIN_VOTERS_ABOVE = 37
    TXN_GROUPS = 38
    GROUP_EXISTS = 39
    NOT_VOTER = 40
    NO_CANDIDATE = 41
    FOUNDED = 42
    STOPPING = 43


# The codes after which the same request may succeed later, as in the Java SDK.
_RETRYABLE_CODES = frozenset(
    {
        ErrorCode.NO_LEADER,
        ErrorCode.BUSY,
        ErrorCode.NOT_ACCEPTING,
        ErrorCode.NOT_CAUGHT_UP,
        ErrorCode.MEMBER_IS_LEADER,
        ErrorCode.FORMING,
        ErrorCode.NO_CANDIDATE,
        ErrorCode.FOUNDED,
        ErrorCode.STOPPING,
    }
)


def error_code(number: int) -> ErrorCode | int:
    """The ErrorCode of a number, or the number itself for a code this SDK does not know."""
    try:
        return ErrorCode(number)
    except ValueError:
        return number


class RatchetError(Exception):
    """The base class of every error of the SDK."""

    @property
    def retryable(self) -> bool:
        """Whether the same request may succeed when it is tried again."""
        return False

    @property
    def not_taken(self) -> bool:
        """Whether the server did not take the request, so a resend cannot apply it twice."""
        return False


class LibraryError(RatchetError):
    """librr_client was not found, could not be loaded, or is a version this SDK cannot use."""


class InvalidArgumentError(RatchetError, ValueError):
    """librr_client refused an argument (RRC_ERR_ARG). Nothing was sent.

    The SDK checks its arguments before it calls the library and raises ValueError itself, so this
    is a limit that only the library knows, such as a message that cannot fit in a frame.
    """


class ConnectionFailedError(RatchetError):
    """A connect, read or write failed, or the peer closed the connection.

    The connection is closed, and the next request opens a new one. When the failure came during a
    request, its outcome is unknown.
    """

    @property
    def retryable(self) -> bool:
        return True


class RequestTimeoutError(ConnectionFailedError):
    """No answer came within the time limit. The outcome of the request is unknown."""


class TlsError(RatchetError):
    """The TLS files could not be read, the handshake failed, or a node did not present the server
    identity."""


class ProtocolError(RatchetError):
    """The server sent a frame that librr_client does not accept: the library and the server do not
    match."""


class ServerError(RatchetError):
    """The server refused the request."""

    def __init__(self, message: str, code: ErrorCode | int, *, not_taken: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self._not_taken = not_taken

    @property
    def retryable(self) -> bool:
        return self.code in _RETRYABLE_CODES

    @property
    def not_taken(self) -> bool:
        return self._not_taken


class StaleVersionError(ServerError):
    """The settings or the ACL table changed since they were read (TOPIC_VERSION, ACL_VERSION): read
    them again, and try again."""

    @property
    def retryable(self) -> bool:
        return True


class RejectedError(RatchetError):
    """A validate hook of an extension rejected a publish."""

    def __init__(self, message: str, *, extension: str, code: int, text: str) -> None:
        super().__init__(message)
        self.extension = extension
        self.code = code
        self.text = text


class SubscriptionEndedError(RatchetError):
    """The server ended a subscription for good, or it was closed."""

    def __init__(self, message: str, code: ErrorCode | int | None = None) -> None:
        super().__init__(message)
        self.code = code


class CreatedButNotReadError(RatchetError):
    """A topic was created, but it was gone when the client read it back: someone deleted it in
    between. The create took effect; nothing is retried."""

    def __init__(self, message: str, *, topic_name: str, topic_id: int) -> None:
        super().__init__(message)
        self.topic_name = topic_name
        self.topic_id = topic_id
