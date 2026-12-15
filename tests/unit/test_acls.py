"""client.admin.acls and its values, against a fake librr_client."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from ratchetrelay import (
    AclAction,
    AclChange,
    AclRule,
    AclTable,
    Client,
    ErrorCode,
    ServerError,
    StaleVersionError,
    TlsConfig,
)
from ratchetrelay._native import types as t
from tests.unit.fake_native import IDENTITY, FakeNative

FAILED = t.RRC_ERR_SERVER
ALICE = "spiffe://example.org/app/alice"


@pytest.fixture
def client(native: FakeNative, tls: TlsConfig) -> Iterator[Client]:
    with Client("n1:1", tls, IDENTITY, timeout=5) as c:
        yield c


def test_action_bits() -> None:
    assert AclAction.PUBLISH.value == t.RRC_ACL_PUBLISH
    assert AclAction.MONITOR.value == t.RRC_ACL_MONITOR
    assert AclAction._of_bits(3) == AclAction.PUBLISH | AclAction.CONSUME
    # A bit this SDK does not know is left out.
    assert AclAction._of_bits(4 | 64) == AclAction.ADMIN
    assert AclAction._of_bits(0) == AclAction(0)


def test_change_rows_chain_and_keep_their_order() -> None:
    change = (
        AclChange(5)
        .grant(ALICE, "orders-*", AclAction.PUBLISH | AclAction.CONSUME)
        .revoke("spiffe://example.org/app/*", "orders", AclAction.ADMIN)
        .remove_principal("spiffe://example.org/old")
    )

    assert change.expected_version == 5
    assert change._rows == [
        (t.RRC_ACL_ADD, ALICE.encode(), b"orders-*", 3),
        (t.RRC_ACL_REMOVE, b"spiffe://example.org/app/*", b"orders", 4),
        (t.RRC_ACL_REMOVE_PRINCIPAL, b"spiffe://example.org/old", b"", 0),
    ]
    assert repr(change) == "AclChange(expected_version=5, rows=3)"


def test_a_change_holds_at_most_64_rows() -> None:
    change = AclChange(1)

    for i in range(64):
        change.grant(f"p{i}", "t", AclAction.PUBLISH)

    with pytest.raises(ValueError, match="at most 64 rows"):
        change.grant("p64", "t", AclAction.PUBLISH)

    with pytest.raises(ValueError, match="at most 64 rows"):
        change.remove_principal("p65")

    assert len(change._rows) == 64


@pytest.mark.parametrize(
    ("add", "error"),
    [
        (lambda c: c.grant(ALICE, "t", AclAction(0)), ValueError),
        (lambda c: c.grant(ALICE, "t", 1), TypeError),
        (lambda c: c.grant("", "t", AclAction.ADMIN), ValueError),
        (lambda c: c.grant("a*b", "t", AclAction.ADMIN), ValueError),
        (lambda c: c.grant(ALICE, "t*x", AclAction.ADMIN), ValueError),
        (lambda c: c.grant(ALICE, "x" * 257, AclAction.ADMIN), ValueError),
        (lambda c: c.grant("p" * 2049, "t", AclAction.ADMIN), ValueError),
        (lambda c: c.grant(ALICE, b"t", AclAction.ADMIN), TypeError),
        (lambda c: c.revoke(ALICE, "", AclAction.ADMIN), ValueError),
        (lambda c: c.remove_principal("a\0b"), ValueError),
    ],
)
def test_change_refuses_a_bad_row(add: object, error: type[Exception]) -> None:
    change = AclChange(1)

    with pytest.raises(error):
        add(change)  # type: ignore[operator]

    assert change._rows == []


def test_change_takes_the_longest_patterns() -> None:
    change = AclChange(0).grant("p" * 2048, "t" * 255 + "*", AclAction.ADMIN)
    assert len(change._rows) == 1


@pytest.mark.parametrize("version", [-1, 2**64])
def test_change_refuses_a_bad_version(version: int) -> None:
    with pytest.raises(ValueError):
        AclChange(version)

    with pytest.raises(TypeError):
        AclChange(True)


def test_rule_checks_its_fields() -> None:
    with pytest.raises(ValueError):
        AclRule("a*b", "t", AclAction.ADMIN)

    with pytest.raises(TypeError):
        AclRule(ALICE, "t", 4)  # type: ignore[arg-type]


def test_list(native: FakeNative, client: Client) -> None:
    native.acl_version = 7
    native.acl_rules = [
        (ALICE.encode(), b"orders-*", 3),
        (b"spiffe://example.org/app/*", b"*", 8 | 64),
    ]

    table = client.admin.acls.list()

    assert table == AclTable(
        7,
        (
            AclRule(ALICE, "orders-*", AclAction.PUBLISH | AclAction.CONSUME),
            AclRule("spiffe://example.org/app/*", "*", AclAction.MONITOR),
        ),
    )
    assert table.change().expected_version == 7


def test_list_of_one_principal(native: FakeNative, client: Client) -> None:
    native.acl_rules = [(ALICE.encode(), b"t", 1), (b"other", b"t", 1)]

    table = client.admin.acls.list(ALICE)

    assert [r.principal for r in table.rules] == [ALICE]
    assert native.calls[-1][2] == ALICE.encode()


def test_change(native: FakeNative, client: Client) -> None:
    native.acl_version = 3
    table = client.admin.acls.list()

    version = client.admin.acls.change(
        table.change()
        .grant(ALICE, "orders", AclAction.PUBLISH)
        .remove_principal("spiffe://example.org/old")
    )

    assert version == 4
    assert native.acl_changes == [
        (
            3,
            [
                (t.RRC_ACL_ADD, ALICE.encode(), b"orders", 1),
                (t.RRC_ACL_REMOVE_PRINCIPAL, b"spiffe://example.org/old", b"", 0),
            ],
        )
    ]


def test_a_stale_change(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.ACL_VERSION)]

    with pytest.raises(StaleVersionError, match="change the ACL rules") as caught:
        client.admin.acls.change(AclChange(1).grant(ALICE, "t", AclAction.ADMIN))

    assert caught.value.code is ErrorCode.ACL_VERSION


def test_a_busy_change_is_retried(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.BUSY)]

    assert client.admin.acls.change(AclChange(1).revoke(ALICE, "t", AclAction.ADMIN)) == 2
    assert [c[0] for c in native.calls] == ["acl_change", "acl_change"]


def test_a_refused_change(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.NOT_FOUND)]

    with pytest.raises(ServerError) as caught:
        client.admin.acls.change(AclChange(1).revoke(ALICE, "t", AclAction.ADMIN))

    assert caught.value.code is ErrorCode.NOT_FOUND


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.admin.acls.change(AclChange(1)),
        lambda c: c.admin.acls.change("grant"),
        lambda c: c.admin.acls.list("a*b"),
        lambda c: c.admin.acls.list(""),
    ],
)
def test_arguments_are_checked_before_anything_is_sent(
    native: FakeNative, client: Client, call: object
) -> None:
    with pytest.raises((ValueError, TypeError)):
        call(client)  # type: ignore[operator]

    assert native.calls == []
