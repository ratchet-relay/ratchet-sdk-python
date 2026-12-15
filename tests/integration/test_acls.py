"""client.admin.acls against a real rrd and librr_client."""

from __future__ import annotations

import pytest

from ratchetrelay import (
    AclAction,
    AclChange,
    AclRule,
    Client,
    ErrorCode,
    ServerError,
    StaleVersionError,
)
from tests.integration.local_rrd import PEER_ID

pytestmark = pytest.mark.integration


def test_grant_revoke_and_remove(client: Client) -> None:
    acls = client.admin.acls
    table = acls.list()

    version = acls.change(
        table.change()
        .grant(PEER_ID, "py-acls-a", AclAction.PUBLISH | AclAction.CONSUME)
        .grant(PEER_ID, "py-acls-b*", AclAction.CONSUME)
    )

    assert version > table.version
    mine = acls.list(PEER_ID)
    assert mine.version == version
    assert set(mine.rules) == {
        AclRule(PEER_ID, "py-acls-a", AclAction.PUBLISH | AclAction.CONSUME),
        AclRule(PEER_ID, "py-acls-b*", AclAction.CONSUME),
    }
    assert set(mine.rules) <= set(acls.list().rules)

    version = acls.change(mine.change().revoke(PEER_ID, "py-acls-a", AclAction.PUBLISH))
    after = acls.list(PEER_ID)
    assert after.version == version
    assert AclRule(PEER_ID, "py-acls-a", AclAction.CONSUME) in after.rules

    acls.change(after.change().remove_principal(PEER_ID))
    assert acls.list(PEER_ID).rules == ()


def test_a_stale_change_takes_nothing(client: Client) -> None:
    acls = client.admin.acls
    old = acls.list()
    acls.change(old.change().grant(PEER_ID, "py-acls-stale-1", AclAction.CONSUME))

    with pytest.raises(StaleVersionError) as caught:
        acls.change(old.change().grant(PEER_ID, "py-acls-stale-2", AclAction.CONSUME))

    assert caught.value.code is ErrorCode.ACL_VERSION
    assert caught.value.retryable
    assert "py-acls-stale-2" not in {r.topic for r in acls.list(PEER_ID).rules}
    acls.change(acls.list().change().remove_principal(PEER_ID))


def test_a_batch_is_all_or_nothing(client: Client) -> None:
    acls = client.admin.acls
    table = acls.list()
    change = (
        table.change()
        .grant(PEER_ID, "py-acls-batch", AclAction.CONSUME)
        .revoke(PEER_ID, "py-acls-never-granted", AclAction.CONSUME)
    )

    with pytest.raises(ServerError) as caught:
        acls.change(change)

    assert caught.value.code is ErrorCode.NOT_FOUND
    assert acls.list().version == table.version


def test_a_full_batch(client: Client) -> None:
    acls = client.admin.acls
    change = acls.list().change()

    for i in range(64):
        change.grant(PEER_ID, f"py-acls-many-{i}", AclAction.CONSUME)

    acls.change(change)

    assert len(acls.list(PEER_ID).rules) == 64
    acls.change(acls.list().change().remove_principal(PEER_ID))
    assert acls.list(PEER_ID).rules == ()


def test_a_new_change_needs_the_current_version(client: Client) -> None:
    with pytest.raises(StaleVersionError):
        client.admin.acls.change(AclChange(0).grant(PEER_ID, "py-acls-zero", AclAction.CONSUME))
