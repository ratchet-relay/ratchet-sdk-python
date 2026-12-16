"""client.cluster over rrc_node_list, rrc_health, rrc_group_list and rrc_cluster_settings."""

from __future__ import annotations

import builtins
from datetime import timedelta
from typing import TYPE_CHECKING

from .._native import types as t
from ..cluster import ClusterHealth, ClusterSettings, DataGroupInfo, NodeHealth, NodeInfo
from ..errors import ProtocolError

if TYPE_CHECKING:
    from .._native.library import GroupCopy
    from ..client import Client, NodeAddress


def _text(raw: bytes) -> str:
    return raw.decode("utf-8", "replace")


def node_info(c: t.Node) -> NodeInfo:
    from ..client import NodeAddress

    host = _text(c.host)

    # The server sends port 0 only for a node with no network address, which never serves clients.
    if not host or not c.port:
        raise ProtocolError(f"a member row without an address: id {int(c.id)}")

    age = int(c.report_age_ms)
    return NodeInfo(
        int(c.id),
        NodeAddress(host, int(c.port)),
        bool(c.voting),
        this_node=bool(c.self),
        read_only=bool(c.read_only),
        founded=bool(c.founded),
        health=NodeHealth._of(int(c.state), int(c.reasons)),
        report_age=None if age == t.RRC_NODE_REPORT_NONE else timedelta(milliseconds=age),
    )


def group_info(copy: GroupCopy) -> DataGroupInfo:
    g = copy.group
    members = [(row, node_info(row)) for row in copy.members]
    leaders = [info for row, info in members if row.leader]
    zone = _text(g.zone)
    tags = min(int(g.tag_count), t.RRC_TAGS_MAX)
    return DataGroupInfo(
        _text(g.name),
        is_cluster=bool(g.is_cluster),
        is_default=bool(g.is_default),
        degraded=bool(g.degraded),
        leader_transfer_running=bool(g.transferring),
        hosted=bool(g.hosted),
        leader=leaders[0] if leaders else None,
        topic_count=int(g.topic_count),
        txlog_bytes=int(g.txlog_bytes),
        zone_filter=zone or None,
        tag_filters=tuple(_text(g.tags[i].value) for i in range(tags)),
        members=tuple(info for _, info in members),
        members_not_open=tuple(info for row, info in members if row.group_not_open),
    )


class NodesImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    def list(self) -> builtins.list[NodeInfo]:
        native = self._client._native

        def read(conn: int) -> tuple[int, builtins.list[NodeInfo]]:
            rc, rows = native.node_list(conn)
            return rc, [node_info(row) for row in rows]

        return self._client._request(read, "list the nodes")

    def health(self, node: str | NodeAddress) -> NodeHealth:
        native = self._client._native

        def read(conn: int) -> tuple[int, NodeHealth]:
            rc, state, reasons = native.health(conn)
            return rc, NodeHealth._of(state, reasons)

        # BUSY is an answer here (a stuck node), not a refusal to wait out.
        return self._client._request_on(node, read, f"health of {node}", retry=False)


class DataGroupsImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    def list(self, *, node: str | NodeAddress | None = None) -> builtins.list[DataGroupInfo]:
        native = self._client._native

        def read(conn: int) -> tuple[int, builtins.list[DataGroupInfo]]:
            rc, groups = native.group_list(conn)
            return rc, [group_info(g) for g in groups]

        if node is None:
            return self._client._request(read, "list the data groups")

        return self._client._request_on(node, read, f"list the data groups on {node}")


class SettingsImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    def get(self) -> ClusterSettings:
        native = self._client._native

        c = self._client._request(native.cluster_settings, "read the cluster settings")
        return ClusterSettings._of(c)


class ClusterImpl:
    __slots__ = ("_client",)

    def __init__(self, client: Client) -> None:
        self._client = client

    @property
    def nodes(self) -> NodesImpl:
        return NodesImpl(self._client)

    @property
    def groups(self) -> DataGroupsImpl:
        return DataGroupsImpl(self._client)

    @property
    def settings(self) -> SettingsImpl:
        return SettingsImpl(self._client)

    def health(self) -> ClusterHealth:
        return ClusterHealth(tuple(self.nodes.list()))
