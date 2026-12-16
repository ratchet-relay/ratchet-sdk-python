"""The cluster: its nodes, data groups, settings and health, the services of ``client.cluster``."""

from __future__ import annotations

import builtins
import enum
from dataclasses import KW_ONLY, dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Protocol

from ._native import types as t

if TYPE_CHECKING:
    from .client import NodeAddress


class HealthState(enum.Enum):
    """How a node is doing, as it reported."""

    OK = "ok"
    DEGRADED = "degraded"
    """It serves, with a fault that its reasons name."""
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"
    """The answering node holds no recent report of it."""


class HealthReason(enum.Flag):
    """Why a node is not OK."""

    EXTENSION_MISSING = t.RRC_HEALTH_EXT_MISSING
    """An extension that a topic enables is not loaded on the node."""
    APPLY_STOPPED = t.RRC_HEALTH_APPLY_STOPPED
    """The node stopped applying a topic's log for one of its extensions."""
    GROUP_NOT_OPEN = t.RRC_HEALTH_GROUP_NOT_OPEN
    """A data group that lists the node is not open on it: DataGroupInfo.members_not_open."""
    CLUSTER_HELD_OUT = t.RRC_HEALTH_CLUSTER_HELD_OUT
    """The node lost its copy of the cluster group and answers every request but health with
    NO_LEADER. Repair: remove the node, wipe its data folder and add it again."""
    LOG_FULL = t.RRC_HEALTH_LOG_FULL
    """The log of a group on the node waits for disk space. Writes to that group on it get BUSY
    (which the client retries) until it hands the lead on."""


_STATES = {
    t.RRC_HEALTH_OK: HealthState.OK,
    t.RRC_HEALTH_DEGRADED: HealthState.DEGRADED,
    t.RRC_HEALTH_UNHEALTHY: HealthState.UNHEALTHY,
}
_KNOWN_REASONS = sum(r.value for r in HealthReason)
_NO_REASONS = HealthReason(0)
# The rank of each state in ClusterHealth.worst_state: an unknown node is worse than a degraded one.
_RANK = {
    HealthState.OK: 0,
    HealthState.DEGRADED: 1,
    HealthState.UNKNOWN: 2,
    HealthState.UNHEALTHY: 3,
}


def _flag(value: object, what: str) -> None:
    if not isinstance(value, bool):
        raise TypeError(f"{what} must be a bool, not {type(value).__name__}")


def _int(value: object, what: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be an int, not {type(value).__name__}")

    if not low <= value <= high:
        raise ValueError(f"{what} is {low} to {high}, not {value}")

    return value


@dataclass(frozen=True, slots=True)
class NodeHealth:
    """The health of a node: its state, the reasons this SDK knows, and the reason bits it does
    not know yet (from a newer server)."""

    state: HealthState
    reasons: HealthReason = _NO_REASONS
    unknown_reason_bits: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.state, HealthState):
            raise TypeError(f"state must be a HealthState, not {type(self.state).__name__}")

        if not isinstance(self.reasons, HealthReason):
            raise TypeError(f"reasons must be a HealthReason, not {type(self.reasons).__name__}")

        _int(self.unknown_reason_bits, "unknown_reason_bits", 0, 0xFFFF_FFFF)

        if self.unknown_reason_bits & _KNOWN_REASONS:
            raise ValueError("unknown_reason_bits holds a reason that HealthReason names")

    @classmethod
    def _of(cls, state: int, reasons: int) -> NodeHealth:
        return cls(
            _STATES.get(state, HealthState.UNKNOWN),
            HealthReason(reasons & _KNOWN_REASONS),
            reasons & ~_KNOWN_REASONS & 0xFFFF_FFFF,
        )


@dataclass(frozen=True, slots=True)
class NodeInfo:
    """A member of the cluster or of a data group, as the answering node knows it."""

    id: int
    address: NodeAddress
    voting: bool
    _: KW_ONLY
    this_node: bool = False
    """The node that answered: the one the client's connection is on."""
    read_only: bool = False
    """It stays without a vote until it is promoted."""
    founded: bool = False
    """In Nodes.list(), on the answering node's own row: it applied the founding member list."""
    health: NodeHealth = NodeHealth(HealthState.UNKNOWN)
    report_age: timedelta | None = None
    """How old the answering node's last health report of it is; None when it never reported."""

    def __post_init__(self) -> None:
        from .client import NodeAddress

        _int(self.id, "id", -(2**31), 2**31 - 1)

        if not isinstance(self.address, NodeAddress):
            raise TypeError(f"address must be a NodeAddress, not {type(self.address).__name__}")

        for name in ("voting", "this_node", "read_only", "founded"):
            _flag(getattr(self, name), name)

        if not isinstance(self.health, NodeHealth):
            raise TypeError(f"health must be a NodeHealth, not {type(self.health).__name__}")

        if self.report_age is not None and not isinstance(self.report_age, timedelta):
            raise TypeError("report_age must be a timedelta or None")


@dataclass(frozen=True, slots=True)
class ClusterHealth:
    """Every member with its health, in the order of the answering node, and the worst state."""

    nodes: tuple[NodeInfo, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.nodes, tuple) or not all(
            isinstance(n, NodeInfo) for n in self.nodes
        ):
            raise TypeError("nodes must be a tuple of NodeInfo")

    @property
    def worst_state(self) -> HealthState:
        """The worst state of a member: OK, then DEGRADED, UNKNOWN, UNHEALTHY. UNKNOWN when there
        is no member."""
        if not self.nodes:
            return HealthState.UNKNOWN

        return max((n.health.state for n in self.nodes), key=_RANK.__getitem__)


@dataclass(frozen=True, slots=True)
class DataGroupInfo:
    """A data group as the answering node knows it. The cluster group, which holds the member list
    and the topic table and no topic, is one too."""

    name: str
    _: KW_ONLY
    is_cluster: bool = False
    is_default: bool = False
    degraded: bool = False
    """A voter is unhealthy, has no recent report or does not have the group open, or no leader is
    known. When the answering node does not host the group: it is a voter by the cluster's table
    and does not have the group open."""
    leader_transfer_running: bool = False
    """The answering node leads the group and moves the lead to another voter."""
    hosted: bool = True
    """The answering node runs this group. When it does not, the members are not known."""
    leader: NodeInfo | None = None
    """The member that leads the group; None when it is not known or the group is not hosted."""
    topic_count: int = 0
    txlog_bytes: int = 0
    """On the answering node, an upper bound of the size of the group's log; 0 when not hosted."""
    zone_filter: str | None = None
    tag_filters: tuple[str, ...] = ()
    members: tuple[NodeInfo, ...] = ()
    members_not_open: tuple[NodeInfo, ...] = ()
    """The members that reported this group as not open on them."""

    def __post_init__(self) -> None:
        if not isinstance(self.name, str):
            raise TypeError(f"name must be a str, not {type(self.name).__name__}")

        for name in ("is_cluster", "is_default", "degraded", "leader_transfer_running", "hosted"):
            _flag(getattr(self, name), name)

        if self.leader is not None and not isinstance(self.leader, NodeInfo):
            raise TypeError("leader must be a NodeInfo or None")

        _int(self.topic_count, "topic_count", 0, 0xFFFF_FFFF)
        _int(self.txlog_bytes, "txlog_bytes", 0, 2**64 - 1)

        for name in ("members", "members_not_open"):
            value = getattr(self, name)

            if not isinstance(value, tuple) or not all(isinstance(n, NodeInfo) for n in value):
                raise TypeError(f"{name} must be a tuple of NodeInfo")

    @property
    def voters(self) -> tuple[NodeInfo, ...]:
        return tuple(n for n in self.members if n.voting)

    @property
    def learners(self) -> tuple[NodeInfo, ...]:
        """The members without a vote."""
        return tuple(n for n in self.members if not n.voting)


_SETTING_RANGES = {
    "max_frame_bytes": (t.RRC_MAX_FRAME_BYTES_MIN, t.RRC_MAX_FRAME_BYTES_MAX),
    "max_inflight_appends": (t.RRC_MAX_INFLIGHT_APPENDS_MIN, t.RRC_MAX_INFLIGHT_APPENDS_MAX),
    "min_voters": (t.RRC_MIN_VOTERS_MIN, t.RRC_MIN_VOTERS_MAX),
    "max_groups": (t.RRC_MAX_GROUPS_MIN, t.RRC_MAX_GROUPS_MAX),
}


@dataclass(frozen=True, slots=True)
class ClusterSettings:
    """The settings that every node of a cluster shares. A cluster takes them at founding."""

    _: KW_ONLY
    max_frame_bytes: int
    """The largest frame between nodes: 64 KiB to 8 MiB. A change needs each node to restart."""
    max_inflight_appends: int
    """Log appends a leader sends a follower before it waits for an answer: 1 to 1024."""
    min_voters: int
    """The fewest voters that removing a node may leave: 2 to 5."""
    max_groups: int
    """The most data groups, the default one included: 1 to 256. It only stops new groups."""

    def __post_init__(self) -> None:
        for name, (low, high) in _SETTING_RANGES.items():
            _int(getattr(self, name), name, low, high)

    @classmethod
    def defaults(cls) -> ClusterSettings:
        """The defaults of the loaded librr_client."""
        from ._native import library

        return cls._of(library.load().cluster_settings_default())

    @classmethod
    def _of(cls, c: t.ClusterSettings) -> ClusterSettings:
        return cls(
            max_frame_bytes=int(c.max_frame_bytes),
            max_inflight_appends=int(c.max_inflight_appends),
            min_voters=int(c.min_voters),
            max_groups=int(c.max_groups),
        )


class Nodes(Protocol):
    """``client.cluster.nodes``: the members of the cluster."""

    def list(self) -> builtins.list[NodeInfo]:
        """The members and their health, as the client's node knows them, in its order. Needs
        monitor or admin on "*"."""
        ...

    def health(self, node: str | NodeAddress) -> NodeHealth:
        """The health of that node, asked on a connection of its own: never redirected, no
        failover. BUSY (the node's Raft thread is stuck) raises a retryable ServerError, and a node
        that cannot be reached ConnectionFailedError: treat both as unhealthy."""
        ...


class DataGroups(Protocol):
    """``client.cluster.groups``: the data groups of the cluster."""

    def list(self, *, node: str | NodeAddress | None = None) -> builtins.list[DataGroupInfo]:
        """The groups as the client's node (or ``node``, on a connection of its own) knows them:
        the cluster group, the default group, then the others in the order they were made. Needs
        monitor or admin on "*"."""
        ...


class Settings(Protocol):
    """``client.cluster.settings``: the settings every node shares."""

    def get(self) -> ClusterSettings:
        """The settings in use, read from the client's node."""
        ...


class Cluster(Protocol):
    """``client.cluster``: the nodes, data groups, settings and health of the cluster."""

    @property
    def nodes(self) -> Nodes: ...

    @property
    def groups(self) -> DataGroups: ...

    @property
    def settings(self) -> Settings: ...

    def health(self) -> ClusterHealth:
        """Every member with its health, from the node list of the client's node."""
        ...
