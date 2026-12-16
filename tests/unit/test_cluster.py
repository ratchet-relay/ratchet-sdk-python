"""client.cluster reads and the cluster values, over a fake librr_client."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import timedelta

import pytest

from ratchetrelay import (
    Client,
    ClusterHealth,
    ClusterSettings,
    ConnectionFailedError,
    DataGroupInfo,
    ErrorCode,
    HealthReason,
    HealthState,
    NodeAddress,
    NodeHealth,
    NodeInfo,
    ProtocolError,
    ServerError,
    TlsConfig,
)
from ratchetrelay._native import types as t
from tests.unit.fake_native import IDENTITY, FakeNative, group, node

FAILED = t.RRC_ERR_SERVER
A = NodeAddress("127.0.0.1", 1)


@pytest.fixture
def client(native: FakeNative, tls: TlsConfig) -> Iterator[Client]:
    with Client("n1:1", tls, IDENTITY, timeout=5) as c:
        yield c


def _info(state: HealthState = HealthState.OK, **fields: object) -> NodeInfo:
    return NodeInfo(1, A, True, health=NodeHealth(state), **fields)  # type: ignore[arg-type]


# Values


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        (t.RRC_HEALTH_OK, HealthState.OK),
        (t.RRC_HEALTH_DEGRADED, HealthState.DEGRADED),
        (t.RRC_HEALTH_UNHEALTHY, HealthState.UNHEALTHY),
        (t.RRC_HEALTH_UNKNOWN, HealthState.UNKNOWN),
        (7, HealthState.UNKNOWN),
    ],
)
def test_health_states(state: int, expected: HealthState) -> None:
    assert NodeHealth._of(state, 0).state is expected


def test_health_reasons_keep_the_unknown_bits_apart() -> None:
    health = NodeHealth._of(t.RRC_HEALTH_DEGRADED, 1 | 16 | 64 | 2**31)

    assert health.reasons == HealthReason.EXTENSION_MISSING | HealthReason.LOG_FULL
    assert health.unknown_reason_bits == 64 | 2**31
    assert [r.value for r in HealthReason] == [1, 2, 4, 8, 16]


def test_node_health_checks() -> None:
    with pytest.raises(ValueError):
        NodeHealth(HealthState.OK, unknown_reason_bits=16)

    with pytest.raises(TypeError):
        NodeHealth("ok")  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        NodeHealth(HealthState.OK, 1)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("states", "worst"),
    [
        ((), HealthState.UNKNOWN),
        ((HealthState.OK,), HealthState.OK),
        ((HealthState.OK, HealthState.DEGRADED), HealthState.DEGRADED),
        ((HealthState.UNKNOWN, HealthState.DEGRADED), HealthState.UNKNOWN),
        ((HealthState.UNHEALTHY, HealthState.UNKNOWN, HealthState.OK), HealthState.UNHEALTHY),
    ],
)
def test_worst_state(states: tuple[HealthState, ...], worst: HealthState) -> None:
    assert ClusterHealth(tuple(_info(s) for s in states)).worst_state is worst


def test_node_info_checks() -> None:
    with pytest.raises(TypeError):
        NodeInfo(1, "127.0.0.1:1", True)  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        NodeInfo(1, A, 1)  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        NodeInfo(1, A, True, report_age=5)  # type: ignore[arg-type]

    assert NodeInfo(1, A, True).health.state is HealthState.UNKNOWN


def test_voters_and_learners() -> None:
    voter = _info()
    learner = NodeInfo(2, A, False)
    info = DataGroupInfo("g", members=(voter, learner))

    assert info.voters == (voter,)
    assert info.learners == (learner,)

    with pytest.raises(TypeError):
        DataGroupInfo("g", members=[voter])  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("name", "low", "high"),
    [
        ("max_frame_bytes", 65536, 8388608),
        ("max_inflight_appends", 1, 1024),
        ("min_voters", 2, 5),
        ("max_groups", 1, 256),
    ],
)
def test_cluster_settings_ranges(no_library: None, name: str, low: int, high: int) -> None:
    values = {"max_frame_bytes": 65536, "max_inflight_appends": 1, "min_voters": 2, "max_groups": 1}
    ClusterSettings(**{**values, name: low})
    ClusterSettings(**{**values, name: high})

    for bad in (low - 1, high + 1):
        with pytest.raises(ValueError):
            ClusterSettings(**{**values, name: bad})

    with pytest.raises(TypeError):
        ClusterSettings(**{**values, name: True})


def test_cluster_settings_defaults_come_from_the_library(native: FakeNative) -> None:
    assert ClusterSettings.defaults() == ClusterSettings(
        max_frame_bytes=262144, max_inflight_appends=4, min_voters=3, max_groups=16
    )


# Nodes


def test_list_nodes(client: Client, native: FakeNative) -> None:
    native.node_rows = [
        node(1, 7001, self=1, founded=1, report_age_ms=0),
        node(
            2,
            7002,
            voting=0,
            read_only=1,
            state=t.RRC_HEALTH_DEGRADED,
            reasons=t.RRC_HEALTH_GROUP_NOT_OPEN,
            report_age_ms=1500,
        ),
        node(3, 7003, state=t.RRC_HEALTH_UNKNOWN, report_age_ms=t.RRC_NODE_REPORT_NONE),
    ]
    first, second, third = client.cluster.nodes.list()

    assert first == NodeInfo(
        1,
        NodeAddress("127.0.0.1", 7001),
        True,
        this_node=True,
        founded=True,
        health=NodeHealth(HealthState.OK),
        report_age=timedelta(0),
    )
    assert (second.voting, second.read_only, second.this_node) == (False, True, False)
    assert second.health == NodeHealth(HealthState.DEGRADED, HealthReason.GROUP_NOT_OPEN)
    assert second.report_age == timedelta(milliseconds=1500)
    assert third.health.state is HealthState.UNKNOWN
    assert third.report_age is None
    assert [c[0] for c in native.calls] == ["node_list"]


def test_a_row_without_an_address_is_a_protocol_error(client: Client, native: FakeNative) -> None:
    native.node_rows = [node(1, 0)]

    with pytest.raises(ProtocolError):
        client.cluster.nodes.list()


def test_list_nodes_retries_busy(client: Client, native: FakeNative) -> None:
    native.topic_answers = [(FAILED, ErrorCode.BUSY)]
    native.node_rows = [node(1, 7001)]

    assert len(client.cluster.nodes.list()) == 1
    assert [c[0] for c in native.calls] == ["node_list", "node_list"]


def test_cluster_health(client: Client, native: FakeNative) -> None:
    native.node_rows = [node(1, 7001), node(2, 7002, state=t.RRC_HEALTH_UNHEALTHY)]
    health = client.cluster.health()

    assert health.worst_state is HealthState.UNHEALTHY
    assert [n.id for n in health.nodes] == [1, 2]


def test_node_health_asks_that_node_alone(client: Client, native: FakeNative) -> None:
    native.health_of = (t.RRC_HEALTH_DEGRADED, t.RRC_HEALTH_LOG_FULL | 128)
    health = client.cluster.nodes.health("other:9")

    assert health == NodeHealth(HealthState.DEGRADED, HealthReason.LOG_FULL, 128)
    (_, conn, _) = native.calls[0]
    assert native.connects[-1] == ("other", 9)
    assert conn in native.closed


def test_node_health_busy_raises_at_once(client: Client, native: FakeNative) -> None:
    native.topic_answers = [(FAILED, ErrorCode.BUSY)] * 5

    with pytest.raises(ServerError) as caught:
        client.cluster.nodes.health(NodeAddress("other", 9))

    assert caught.value.code is ErrorCode.BUSY
    assert caught.value.retryable
    assert len(native.calls) == 1


def test_node_health_of_an_unreachable_node(client: Client, native: FakeNative) -> None:
    native.refusals[("other", 9)] = [(t.RRC_ERR_IO, 0)]

    with pytest.raises(ConnectionFailedError):
        client.cluster.nodes.health("other:9")


@pytest.mark.parametrize(("arg", "error"), [("nope", ValueError), (9, TypeError)])
def test_node_health_checks_the_node(
    client: Client, native: FakeNative, arg: object, error: type[Exception]
) -> None:
    connects = len(native.connects)

    with pytest.raises(error):
        client.cluster.nodes.health(arg)  # type: ignore[arg-type]

    assert len(native.connects) == connects


# Data groups


def test_list_groups(client: Client, native: FakeNative) -> None:
    one = node(1, 7001, leader=1)
    two = node(2, 7002, group_not_open=1)
    three = node(3, 7003, voting=0)
    tagged = group("orders", [one, two, three], topic_count=4, txlog_bytes=1 << 30, zone=b"eu-1")
    tagged.group.tag_count = 2
    tagged.group.tags[0].value = b"ssd"
    tagged.group.tags[1].value = b"fast"
    native.group_rows = [
        group("cluster", [one], is_cluster=1),
        group("default", [one], is_default=1, degraded=1, transferring=1),
        tagged,
        group("far", [], hosted=0, leader_id=9, leader_port=7009, leader_host=b"10.0.0.9"),
    ]
    cluster, default, orders, far = client.cluster.groups.list()

    assert (cluster.name, cluster.is_cluster, cluster.is_default) == ("cluster", True, False)
    assert (default.is_default, default.degraded, default.leader_transfer_running) == (
        True,
        True,
        True,
    )
    assert orders.leader is not None and orders.leader.id == 1
    assert [n.id for n in orders.members] == [1, 2, 3]
    assert [n.id for n in orders.voters] == [1, 2]
    assert [n.id for n in orders.learners] == [3]
    assert [n.id for n in orders.members_not_open] == [2]
    assert (orders.topic_count, orders.txlog_bytes) == (4, 1 << 30)
    assert (orders.zone_filter, orders.tag_filters) == ("eu-1", ("ssd", "fast"))
    assert cluster.zone_filter is None and cluster.tag_filters == ()
    # Not hosted: no members, so no leader row, even when a report names the leader.
    assert (far.hosted, far.leader, far.members) == (False, None, ())


def test_list_groups_on_a_node(client: Client, native: FakeNative) -> None:
    native.group_rows = [group("cluster", [node(1, 7001)], is_cluster=1)]
    groups = client.cluster.groups.list(node="other:9")

    assert [g.name for g in groups] == ["cluster"]
    assert native.connects[-1] == ("other", 9)
    assert native.calls[0][1] in native.closed


def test_list_groups_refused(client: Client, native: FakeNative) -> None:
    native.topic_answers = [(FAILED, ErrorCode.DENIED)]

    with pytest.raises(ServerError) as caught:
        client.cluster.groups.list()

    assert caught.value.code is ErrorCode.DENIED


# Settings


def test_settings(client: Client, native: FakeNative) -> None:
    native.settings = t.ClusterSettings(1 << 20, 64, 2, 32)

    assert client.cluster.settings.get() == ClusterSettings(
        max_frame_bytes=1 << 20, max_inflight_appends=64, min_voters=2, max_groups=32
    )


def test_a_closed_client_refuses(client: Client, native: FakeNative) -> None:
    client.close()

    for call in (
        client.cluster.nodes.list,
        client.cluster.groups.list,
        client.cluster.settings.get,
        client.cluster.health,
        lambda: client.cluster.nodes.health("other:9"),
    ):
        with pytest.raises(RuntimeError):
            call()
