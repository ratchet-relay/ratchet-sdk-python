"""The error classes and the mapping from a librr_client status."""

from __future__ import annotations

import pytest

from ratchetrelay._native import types as t
from ratchetrelay._native.errors import BREAKS_CONNECTION, from_status
from ratchetrelay.errors import (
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

RETRYABLE = {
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


@pytest.mark.parametrize("code", list(ErrorCode))
def test_server_error_retryable_follows_the_java_sdk(code: ErrorCode) -> None:
    assert ServerError("x", code).retryable == (code in RETRYABLE)


def test_codes_are_numbered_without_gaps() -> None:
    assert [c.value for c in ErrorCode] == list(range(1, len(ErrorCode) + 1))


def test_error_code_keeps_an_unknown_number() -> None:
    assert error_code(6) is ErrorCode.BUSY
    assert error_code(999) == 999
    assert not isinstance(error_code(999), ErrorCode)


def test_base_flags() -> None:
    assert not RatchetError("x").retryable
    assert not RatchetError("x").not_taken
    assert ConnectionFailedError("x").retryable
    assert RequestTimeoutError("x").retryable
    assert not TlsError("x").retryable
    assert StaleVersionError("x", ErrorCode.TOPIC_VERSION).retryable
    assert isinstance(InvalidArgumentError("x"), ValueError)


@pytest.mark.parametrize(
    ("status", "cls"),
    [
        (t.RRC_ERR_ARG, InvalidArgumentError),
        (t.RRC_ERR_IO, ConnectionFailedError),
        (t.RRC_ERR_REDIRECTS, ConnectionFailedError),
        (t.RRC_ERR_TIMEOUT, RequestTimeoutError),
        (t.RRC_ERR_TLS, TlsError),
        (t.RRC_ERR_IDENTITY, TlsError),
        (t.RRC_ERR_PROTOCOL, ProtocolError),
        (-99, ProtocolError),
        (t.RRC_ERR_NOMEM, MemoryError),
    ],
)
def test_status_classes(status: int, cls: type[BaseException]) -> None:
    error = from_status(status, "what happened", context="send to t on n:1")
    assert type(error) is cls
    assert str(error) == "send to t on n:1: what happened"


def test_no_context_no_prefix() -> None:
    assert str(from_status(t.RRC_ERR_IO, "lost", context="")) == "lost"


def test_server_error() -> None:
    error = from_status(
        t.RRC_ERR_SERVER,
        "server error",
        context="send to t",
        server_error=ErrorCode.BUSY,
        server_text="the server is busy",
        not_taken=True,
    )
    assert type(error) is ServerError
    assert error.code is ErrorCode.BUSY
    assert error.not_taken
    assert str(error) == "send to t: the server is busy (BUSY)"


def test_server_error_with_an_unknown_code() -> None:
    error = from_status(t.RRC_ERR_SERVER, "", context="", server_error=999, server_text="new")
    assert isinstance(error, ServerError)
    assert error.code == 999
    assert str(error) == "new (code 999)"


@pytest.mark.parametrize("code", [ErrorCode.TOPIC_VERSION, ErrorCode.ACL_VERSION])
def test_stale_version(code: ErrorCode) -> None:
    error = from_status(t.RRC_ERR_SERVER, "", context="", server_error=code)
    assert type(error) is StaleVersionError
    assert error.code is code


def test_rejected() -> None:
    error = from_status(
        t.RRC_ERR_REJECTED, "", context="send to t", rejection=(7, "rr_protobuf", "bad field")
    )
    assert isinstance(error, RejectedError)
    assert (error.extension, error.code, error.text) == ("rr_protobuf", 7, "bad field")
    assert str(error) == "send to t: rejected by the extension rr_protobuf (code 7): bad field"


def test_ended() -> None:
    error = from_status(t.RRC_ERR_ENDED, "ended", context="", server_error=ErrorCode.TOPIC_DELETED)
    assert isinstance(error, SubscriptionEndedError)
    assert error.code is ErrorCode.TOPIC_DELETED

    plain = from_status(t.RRC_ERR_ENDED, "ended", context="")
    assert isinstance(plain, SubscriptionEndedError)
    assert plain.code is None


def test_what_breaks_the_connection() -> None:
    assert {
        t.RRC_ERR_IO,
        t.RRC_ERR_TLS,
        t.RRC_ERR_PROTOCOL,
        t.RRC_ERR_REDIRECTS,
        t.RRC_ERR_IDENTITY,
    } == BREAKS_CONNECTION
