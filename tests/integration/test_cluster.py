"""client.cluster reads against a standalone rrd."""

from __future__ import annotations

import pytest

from ratchetrelay import (
    Client,
    ClusterSettings,
    ConnectionFailedError,
    ErrorCode,
    HealthReason,
    HealthState,
    NodeAddress,
    ServerError,
)
from tests.integration.local_rrd import SERVER_IDENTITY, LocalRrd, free_port

pytestmark = pytest.mark.integration


def test_list_nodes(client: Client, rrd: LocalRrd) -> None:
    (only,) = client.cluster.nodes.list()

    assert only.address == rrd.address
    assert (only.voting, only.this_node, only.read_only, only.founded) == (True, True, False, True)
    assert only.health.state is HealthState.OK
    assert only.health.reasons == HealthReason(0)
    assert only.report_age is not None


def test_cluster_health(client: Client) -> None:
    health = client.cluster.health()

    assert health.worst_state is HealthState.OK
    assert len(health.nodes) == 1


def test_node_health(client: Client, rrd: LocalRrd) -> None:
    health = client.cluster.nodes.health(rrd.address)

    assert health.state is HealthState.OK
    assert health.unknown_reason_bits == 0


def test_health_of_a_node_that_is_down(client: Client) -> None:
    with pytest.raises(ConnectionFailedError):
        client.cluster.nodes.health(NodeAddress("127.0.0.1", free_port()))


def test_list_groups(client: Client, rrd: LocalRrd) -> None:
    cluster, default, *others = client.cluster.groups.list()

    assert (cluster.name, cluster.is_cluster, cluster.is_default) == ("cluster", True, False)
    assert (default.name, default.is_cluster, default.is_default) == ("default", False, True)
    assert others == []

    for g in (cluster, default):
        assert g.hosted
        assert not g.degraded
        assert g.leader is not None
        assert g.leader.address == rrd.address
        assert [n.address for n in g.voters] == [rrd.address]
        assert g.learners == ()
        assert g.members_not_open == ()
        assert g.txlog_bytes > 0

    assert cluster.topic_count == 0
    # The module's topic is in the default group.
    assert default.topic_count >= 1


def test_list_groups_on_a_node(client: Client, rrd: LocalRrd) -> None:
    names = [g.name for g in client.cluster.groups.list(node=rrd.address)]

    assert names[:2] == ["cluster", "default"]


def test_settings(client: Client) -> None:
    # The rrd of the tests founds itself with the defaults.
    assert client.cluster.settings.get() == ClusterSettings.defaults()


def test_reading_the_cluster_needs_monitor(rrd: LocalRrd) -> None:
    with Client(rrd.address, rrd.peer_tls(), SERVER_IDENTITY) as peer:
        for call in (peer.cluster.nodes.list, peer.cluster.groups.list):
            with pytest.raises(ServerError) as caught:
                call()

            assert caught.value.code is ErrorCode.DENIED
