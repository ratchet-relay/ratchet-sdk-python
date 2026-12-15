"""client.admin.acls over rrc_acl_list and rrc_acl_change."""

from __future__ import annotations

from typing import TYPE_CHECKING

from .._native import types as t
from ..admin import AclAction, AclChange, AclRule, AclTable, acl_pattern

if TYPE_CHECKING:
    from ..client import Client


def _text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


class AclsImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    def list(self, principal: str | None = None) -> AclTable:
        raw = (
            None
            if principal is None
            else acl_pattern(principal, "a principal pattern", t.RRC_ACL_PRINCIPAL_MAX)
        )
        native = self._client._native

        def read(conn: int) -> tuple[int, AclTable]:
            rc, rules, version = native.acl_list(conn, raw)
            table = AclTable(
                version,
                tuple(
                    AclRule(_text(p), _text(topic), AclAction._of_bits(actions))
                    for p, topic, actions in rules
                ),
            )
            return rc, table

        what = "list the ACL rules" if principal is None else f"list the ACL rules of {principal}"
        return self._client._request(read, what)

    def change(self, change: AclChange) -> int:
        if not isinstance(change, AclChange):
            raise TypeError(f"change must be an AclChange, not {type(change).__name__}")

        if not change._rows:
            raise ValueError("an AclChange needs at least one row")

        rows = (t.AclRow * len(change._rows))()

        for row, (op, principal, topic, actions) in zip(rows, change._rows, strict=True):
            row.op = op
            row.rule.principal = principal
            row.rule.topic = topic
            row.rule.actions = actions

        native = self._client._native
        expected = change.expected_version

        def apply(conn: int) -> tuple[int, int]:
            return native.acl_change(conn, expected, rows)

        return self._client._request(apply, "change the ACL rules")
