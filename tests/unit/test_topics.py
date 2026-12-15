"""client.admin.topics against a fake librr_client: what each call sends and how its answer maps."""

from __future__ import annotations

import ctypes
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone

import pytest

from ratchetrelay import (
    Client,
    ConnectionFailedError,
    CreatedButNotReadError,
    Encryption,
    ErrorCode,
    ExtensionChange,
    ExtensionImpact,
    MessageId,
    NodeAddress,
    Retention,
    SampledMessage,
    ServerError,
    StaleVersionError,
    TlsConfig,
    TopicChange,
    TopicOptions,
    TopicSetting,
)
from ratchetrelay._native import library
from ratchetrelay._native import types as t
from tests.unit.fake_native import IDENTITY, FakeNative

FAILED = t.RRC_ERR_SERVER


@pytest.fixture
def client(native: FakeNative, tls: TlsConfig) -> Iterator[Client]:
    with Client("n1:1", tls, IDENTITY, timeout=5) as c:
        yield c


def _extensions(options: t.TopicOptions) -> list[bytes]:
    return [options.extensions[i] for i in range(options.extension_count)]


def test_create_sends_the_server_defaults(native: FakeNative, client: Client) -> None:
    info = client.admin.topics.create("orders")

    sent = native.created[0]
    assert (sent.partitions, sent.max_message_bytes, sent.segment_bytes) == (0, 0, 0)
    assert sent.retention_ms == t.RRC_RETENTION_DEFAULT
    assert sent.encryption == t.RRC_ENC_DEFAULT
    assert sent.extension_count == 0
    assert not sent.extensions
    assert sent.group is None
    assert sent.create_group == 0
    assert sent.force == 0
    assert info.name == "orders"
    assert info.id == 1
    assert [c[0] for c in native.calls] == ["create", "list"]
    # The read-back asks for the exact name, on the same connection.
    assert native.calls[1][1:] == native.calls[0][1:]


def test_create_sends_each_option(native: FakeNative, client: Client) -> None:
    client.admin.topics.create(
        "orders",
        TopicOptions(
            partitions=4,
            max_message_bytes=2048,
            segment_bytes=1 << 20,
            retention=timedelta(days=1, microseconds=1500),
            encryption=Encryption.OFF,
            new_group="g1",
            extensions=["protobuf", "audit"],
        ),
    )

    sent = native.created[0]
    assert (sent.partitions, sent.max_message_bytes, sent.segment_bytes) == (4, 2048, 1 << 20)
    # Cut to whole milliseconds.
    assert sent.retention_ms == 86_400_001
    assert sent.encryption == t.RRC_ENC_OFF
    assert _extensions(sent) == [b"protobuf", b"audit"]
    assert (sent.group, sent.create_group) == (b"g1", 1)


@pytest.mark.parametrize(
    ("options", "retention_ms", "group"),
    [
        (TopicOptions(retention=Retention.forever()), t.RRC_RETENTION_FOREVER, (None, 0)),
        (TopicOptions(retention=Retention.server_default()), 0, (None, 0)),
        (TopicOptions(group="g2"), 0, (b"g2", 0)),
    ],
)
def test_create_retention_and_group(
    native: FakeNative,
    client: Client,
    options: TopicOptions,
    retention_ms: int,
    group: tuple[bytes | None, int],
) -> None:
    client.admin.topics.create("orders", options)

    sent = native.created[0]
    assert sent.retention_ms == retention_ms
    assert (sent.group, sent.create_group) == group


def test_a_topic_gone_before_the_read_back(native: FakeNative, client: Client) -> None:
    native.vanish_on_create = True

    with pytest.raises(CreatedButNotReadError, match="created with id 1") as caught:
        client.admin.topics.create("orders")

    assert (caught.value.topic_name, caught.value.topic_id) == ("orders", 1)
    assert not caught.value.retryable
    assert [c[0] for c in native.calls] == ["create", "list"]


def test_a_busy_create_is_retried(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.BUSY)]

    assert client.admin.topics.create("orders").name == "orders"
    assert [c[0] for c in native.calls] == ["create", "create", "list"]


def test_a_refused_create_reads_nothing(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.TOPIC_EXISTS)]

    with pytest.raises(ServerError, match="create topic orders") as caught:
        client.admin.topics.create("orders")

    assert caught.value.code is ErrorCode.TOPIC_EXISTS
    assert [c[0] for c in native.calls] == ["create"]


def test_a_failed_read_back_is_raised(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(t.RRC_OK, 0), (FAILED, ErrorCode.DENIED)]

    with pytest.raises(ServerError, match="read topic orders after its create"):
        client.admin.topics.create("orders")

    assert [c[0] for c in native.calls] == ["create", "list"]


def test_get_maps_every_field(native: FakeNative, client: Client) -> None:
    raw = native.add_topic(
        "orders",
        group=b"g1",
        partitions=3,
        max_message_bytes=4096,
        segment_bytes=1 << 26,
        retention_ms=3_600_000,
        messages=42,
        encrypted=1,
        settings_version=5,
        ext_version=2,
        extension_count=2,
    )
    raw.extensions[0].value = b"protobuf"
    raw.extensions[1].value = b"audit"
    native.topics[b"orders"] = raw

    info = client.admin.topics.get("orders")

    assert info is not None
    assert (info.name, info.id, info.group, info.partitions) == ("orders", 1, "g1", 3)
    assert (info.max_message_bytes, info.segment_bytes) == (4096, 1 << 26)
    assert info.retention == Retention.of(timedelta(hours=1))
    assert (info.message_count, info.encrypted) == (42, True)
    assert (info.settings_version, info.extension_version) == (5, 2)
    assert info.extensions == ("protobuf", "audit")


def test_a_retention_of_zero_keeps_for_ever(native: FakeNative, client: Client) -> None:
    native.add_topic("orders", retention_ms=0)

    info = client.admin.topics.get("orders")

    assert info is not None
    assert info.retention.is_forever


def test_get_keeps_only_the_exact_name(native: FakeNative, client: Client) -> None:
    native.add_topic("orders-old")

    assert client.admin.topics.get("orders") is None
    assert native.calls[0][0] == "list"
    assert native.calls[0][2] == b"orders"


def test_get_ignores_a_row_of_another_name(
    native: FakeNative, client: Client, monkeypatch: pytest.MonkeyPatch
) -> None:
    other = native.add_topic("orders-old")
    monkeypatch.setattr(native, "topic_list", lambda conn, pattern: (t.RRC_OK, [other]))

    assert client.admin.topics.get("orders") is None

    with pytest.raises(CreatedButNotReadError):
        client.admin.topics.create("orders")


def test_list(native: FakeNative, client: Client) -> None:
    for name in ("a1", "a2", "b1"):
        native.add_topic(name)

    topics = client.admin.topics
    assert [i.name for i in topics.list()] == ["a1", "a2", "b1"]
    assert [i.name for i in topics.list("a*")] == ["a1", "a2"]
    assert [i.name for i in topics.list("b1")] == ["b1"]
    assert [c[2] for c in native.calls] == [b"", b"a*", b"b1"]


def test_list_from_one_node(native: FakeNative, client: Client) -> None:
    native.add_topic("orders")
    own = client.peer

    topics = client.admin.topics.list(node="n2:7")
    topics += client.admin.topics.list(node=NodeAddress("n3", 8))

    assert [i.name for i in topics] == ["orders", "orders"]
    assert native.connects[-2:] == [("n2", 7), ("n3", 8)]
    # Each connection of its own is closed; the client's connection stays.
    assert [native.open[c] for c in native.open] == [(own.host, own.port)]
    assert client.peer == own


def test_list_from_one_node_has_no_failover(native: FakeNative, client: Client) -> None:
    native.refusals[("n2", 7)] = [(t.RRC_ERR_IO, 0)]

    with pytest.raises(ConnectionFailedError, match="connect to n2:7"):
        client.admin.topics.list(node="n2:7")

    assert native.connects[-1] == ("n2", 7)
    assert all(c[0] != "list" for c in native.calls)


def test_list_from_one_node_closes_after_a_refusal(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.DENIED)]
    before = set(native.open)

    with pytest.raises(ServerError, match="list topics on n2:7"):
        client.admin.topics.list(node="n2:7")

    assert set(native.open) == before


def _topic(native: FakeNative, client: Client) -> TopicChange:
    native.add_topic("orders", settings_version=4)
    info = client.admin.topics.get("orders")
    assert info is not None
    return TopicChange(
        info,
        retention=Retention.forever(),
        max_message_bytes=512,
        segment_bytes=1 << 20,
        confirm_reduction=True,
    )


def test_update_sends_the_change(native: FakeNative, client: Client) -> None:
    change = _topic(native, client)
    native.alter_info = t.TopicAlterInfo(
        topic_id=1,
        settings_version=5,
        changed=t.RRC_ALTER_RETENTION | t.RRC_ALTER_MAX_MESSAGE,
        reductions=t.RRC_ALTER_MAX_MESSAGE,
        old_retention_ms=86_400_000,
        new_retention_ms=0,
        old_max_message_bytes=1024,
        new_max_message_bytes=512,
        old_segment_bytes=1 << 20,
        new_segment_bytes=1 << 20,
        detach_files=2,
        detach_bytes=300,
        detach_messages=40,
    )

    impact = client.admin.topics.update(change)

    sent, dry_run, confirm = native.altered[0]
    assert sent.mask == t.RRC_ALTER_RETENTION | t.RRC_ALTER_MAX_MESSAGE | t.RRC_ALTER_SEGMENT
    assert sent.expected_version == 4
    # In a change, a retention of 0 keeps for ever.
    assert (sent.retention_ms, sent.max_message_bytes, sent.segment_bytes) == (0, 512, 1 << 20)
    assert (dry_run, confirm) == (False, True)
    assert native.calls[-1][2] == b"orders"
    assert (impact.topic_id, impact.settings_version) == (1, 5)
    assert impact.changed == {TopicSetting.RETENTION, TopicSetting.MAX_MESSAGE_BYTES}
    assert impact.reductions == {TopicSetting.MAX_MESSAGE_BYTES}
    assert impact.old_retention == Retention.of(timedelta(days=1))
    assert impact.new_retention == Retention.forever()
    assert (impact.old_max_message_bytes, impact.new_max_message_bytes) == (1024, 512)
    assert (impact.old_segment_bytes, impact.new_segment_bytes) == (1 << 20, 1 << 20)
    assert (impact.removed_files, impact.removed_bytes, impact.removed_messages) == (2, 300, 40)
    assert impact.measured


def test_update_sends_only_what_changes(native: FakeNative, client: Client) -> None:
    change = _topic(native, client)

    client.admin.topics.update(TopicChange(change.topic, retention=timedelta(hours=1)))

    sent, _, confirm = native.altered[0]
    assert (sent.mask, sent.retention_ms, confirm) == (t.RRC_ALTER_RETENTION, 3_600_000, False)


def test_preview_update_is_a_dry_run(native: FakeNative, client: Client) -> None:
    change = _topic(native, client)
    native.alter_info = t.TopicAlterInfo(not_hosted=1)

    impact = client.admin.topics.preview_update(change)

    assert native.altered[0][1] is True
    assert not impact.measured


def test_a_stale_update(native: FakeNative, client: Client) -> None:
    change = _topic(native, client)
    native.topic_answers = [(FAILED, ErrorCode.TOPIC_VERSION)]

    with pytest.raises(StaleVersionError, match="update topic orders"):
        client.admin.topics.update(change)


def test_delete(native: FakeNative, client: Client) -> None:
    native.drop_info = t.TopicDropInfo(
        topic_id=9,
        partitions=2,
        messages=10,
        bytes=2000,
        acl_rules=1,
        consumers=3,
        cursors=4,
        staged_txns=5,
        prepared_txns=6,
        group=b"g1",
        group_bytes=7000,
    )

    impact = client.admin.topics.delete("orders")

    assert native.dropped == [False]
    assert native.calls[-1][2] == b"orders"
    assert (impact.topic_id, impact.partitions, impact.messages, impact.bytes) == (9, 2, 10, 2000)
    assert (impact.acl_rules, impact.consumers, impact.cursors) == (1, 3, 4)
    assert (impact.staged_transactions, impact.prepared_transactions) == (5, 6)
    assert (impact.dropped_group, impact.group_bytes, impact.measured) == ("g1", 7000, True)


def test_preview_delete_keeps_the_group(native: FakeNative, client: Client) -> None:
    native.drop_info = t.TopicDropInfo(not_hosted=1)

    impact = client.admin.topics.preview_delete("orders")

    assert native.dropped == [True]
    assert impact.dropped_group is None
    assert not impact.measured


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.admin.topics.create("a*"),
        lambda c: c.admin.topics.create("a", options={}),
        lambda c: c.admin.topics.get("*"),
        lambda c: c.admin.topics.get(""),
        lambda c: c.admin.topics.list("a*b"),
        lambda c: c.admin.topics.list(node="nohost"),
        lambda c: c.admin.topics.list(node=5),
        lambda c: c.admin.topics.update("orders"),
        lambda c: c.admin.topics.delete("a*"),
        lambda c: c.admin.topics.preview_delete("x" * 256),
    ],
)
def test_arguments_are_checked_before_anything_is_sent(
    native: FakeNative, client: Client, call: object
) -> None:
    connects = len(native.connects)

    with pytest.raises((ValueError, TypeError)):
        call(client)  # type: ignore[operator]

    assert native.calls == []
    assert len(native.connects) == connects


def test_the_extension_names_stay_alive_during_the_call(native: FakeNative, client: Client) -> None:
    client.admin.topics.create("orders", TopicOptions(extensions=["protobuf"]))

    sent = native.created[0]
    assert ctypes.cast(sent.extensions, ctypes.c_void_p).value is not None
    assert _extensions(sent) == [b"protobuf"]


def test_change_extensions(native: FakeNative, client: Client) -> None:
    native.add_topic("orders", ext_version=3)
    info = client.admin.topics.get("orders")
    assert info is not None
    native.ext_info = t.TopicExtInfo(topic_id=1, ext_version=4, added=2, removed=1, enabled=3)

    impact = client.admin.topics.change_extensions(
        ExtensionChange(info, enable=["protobuf", "audit"], disable=["old"])
    )

    assert native.ext_changes == [(3, [b"protobuf", b"audit"], [b"old"], 0, False)]
    assert native.calls[-1][2] == b"orders"
    assert impact == ExtensionImpact(extension_version=4, added=2, removed=1, enabled=3)


def test_preview_extensions_is_a_dry_run(native: FakeNative, client: Client) -> None:
    native.add_topic("orders")
    info = client.admin.topics.get("orders")
    assert info is not None

    client.admin.topics.preview_extensions(ExtensionChange(info, disable=["old"]))

    assert native.ext_changes == [(1, [], [b"old"], 0, True)]


def test_a_stale_extension_change(native: FakeNative, client: Client) -> None:
    native.add_topic("orders")
    info = client.admin.topics.get("orders")
    assert info is not None
    native.topic_answers = [(FAILED, ErrorCode.TOPIC_VERSION)]

    with pytest.raises(StaleVersionError, match="change the extensions of topic orders"):
        client.admin.topics.change_extensions(ExtensionChange(info, enable=["a"]))


def _copy(**fields: object) -> library.SampleCopy:
    values: dict[str, object] = {
        "sequence": 12,
        "commit_time_us": 1_700_000_000_123_456,
        "payload_tag": 2,
        "message_id": bytes(range(1, 17)),
        "value": b"hello",
        "value_size": 5,
    }
    values.update(fields)
    return library.SampleCopy(**values)  # type: ignore[arg-type]


def test_sample(native: FakeNative, client: Client) -> None:
    native.samples = [_copy()]

    sampled = client.admin.topics.sample("orders")

    assert sampled == SampledMessage(
        sequence=12,
        commit_time=datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=timezone.utc),
        message_id=MessageId.from_bytes(bytes(range(1, 17))),
        schema_version=2,
        value=b"hello",
        value_size=5,
    )
    assert native.budgets == [0]
    assert native.calls[-1][2] == b"orders"


def test_sample_above_the_budget(native: FakeNative, client: Client) -> None:
    native.samples = [_copy(value=None, value_size=5000)]

    sampled = client.admin.topics.sample("orders", budget_bytes=100)

    assert sampled is not None
    assert (sampled.value, sampled.value_size) == (None, 5000)
    assert native.budgets == [100]


def test_sample_of_an_empty_topic(native: FakeNative, client: Client) -> None:
    assert client.admin.topics.sample("orders") is None


def test_a_refused_sample(native: FakeNative, client: Client) -> None:
    native.topic_answers = [(FAILED, ErrorCode.LIMIT)]

    with pytest.raises(ServerError, match="sample topic orders") as caught:
        client.admin.topics.sample("orders", budget_bytes=1)

    assert caught.value.code is ErrorCode.LIMIT


@pytest.mark.parametrize(
    ("budget", "error"),
    [(0, ValueError), (2**32, ValueError), (True, TypeError), (1.5, TypeError)],
)
def test_sample_checks_the_budget(
    native: FakeNative, client: Client, budget: object, error: type[Exception]
) -> None:
    with pytest.raises(error):
        client.admin.topics.sample("orders", budget_bytes=budget)  # type: ignore[arg-type]

    assert native.calls == []
