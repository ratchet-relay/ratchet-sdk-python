"""The exception for a librr_client status."""

from __future__ import annotations

from ..errors import (
    ConnectionFailedError,
    ErrorCode,
    InvalidArgumentError,
    ProtocolError,
    RatchetError,
    RejectedError,
    RequestTimeoutError,
    ServerError,
    StaleVersionError,
    SubscriptionEndedError,
    TlsError,
    error_code,
)
from . import types as t

# After these, the connection's link is gone and the library does not open it again by itself: the
# client closes it and connects anew. After RRC_ERR_TIMEOUT the library reopens the link itself.
BREAKS_CONNECTION = frozenset(
    {t.RRC_ERR_IO, t.RRC_ERR_TLS, t.RRC_ERR_PROTOCOL, t.RRC_ERR_REDIRECTS, t.RRC_ERR_IDENTITY}
)

_STALE = frozenset({ErrorCode.TOPIC_VERSION, ErrorCode.ACL_VERSION})


def from_status(
    status: int,
    status_text: str,
    *,
    context: str,
    server_error: int = t.RRC_SRV_NONE,
    server_text: str = "",
    not_taken: bool = False,
    rejection: tuple[int, str, str] | None = None,
) -> BaseException:
    """The exception for a failed call. context names the call and the node, for the message."""
    where = f"{context}: " if context else ""

    if status == t.RRC_ERR_SERVER:
        code = error_code(server_error)
        name = code.name if isinstance(code, ErrorCode) else f"code {server_error}"
        message = f"{where}{server_text} ({name})"
        cls = StaleVersionError if code in _STALE else ServerError
        return cls(message, code, not_taken=not_taken)

    if status == t.RRC_ERR_REJECTED and rejection is not None:
        code_number, extension, text = rejection
        return RejectedError(
            f"{where}rejected by the extension {extension} (code {code_number}): {text}",
            extension=extension,
            code=code_number,
            text=text,
        )

    if status == t.RRC_ERR_ENDED:
        ended = error_code(server_error) if server_error != t.RRC_SRV_NONE else None
        return SubscriptionEndedError(f"{where}{status_text}", ended)

    message = f"{where}{status_text}"
    classes: dict[int, type[RatchetError]] = {
        t.RRC_ERR_ARG: InvalidArgumentError,
        t.RRC_ERR_IO: ConnectionFailedError,
        t.RRC_ERR_REDIRECTS: ConnectionFailedError,
        t.RRC_ERR_TIMEOUT: RequestTimeoutError,
        t.RRC_ERR_TLS: TlsError,
        t.RRC_ERR_IDENTITY: TlsError,
        t.RRC_ERR_PROTOCOL: ProtocolError,
    }

    if status == t.RRC_ERR_NOMEM:
        return MemoryError(message)

    return classes.get(status, ProtocolError)(message)
