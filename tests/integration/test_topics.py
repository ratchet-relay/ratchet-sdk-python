"""client.admin.topics against a real rrd and librr_client."""

from __future__ import annotations

from datetime import timedelta

import pytest

from ratchetrelay import (
    Client,
    ErrorCode,
    InvalidArgumentError,
    Retention,
    ServerError,
    StaleVersionError,
    TopicChange,
    TopicOptions,
    TopicSetting,
)
from tests.integration.local_rrd import LocalRrd

pytestmark = pytest.mark.integration


def test_create_reads_the_topic_back(client: Client) -> None:
    topics = client.admin.topics

    info = topics.create(
        "py-topics-create",
        TopicOptions(
            partitions=1,
            max_message_bytes=2048,
            segment_bytes=1 << 24,
            retention=timedelta(days=2),
        ),
    )

    assert info.name == "py-topics-create"
    assert info.id > 0
    assert info.partitions == 1
    assert (info.max_message_bytes, info.segment_bytes) == (2048, 1 << 24)
    assert info.retention == Retention.of(timedelta(days=2))
    assert info.message_count == 0
    assert (info.settings_version, info.extension_version) == (1, 1)
    assert info.extensions == ()
    assert topics.get("py-topics-create") == info


def test_create_for_ever(client: Client) -> None:
    info = client.admin.topics.create(
        "py-topics-forever", TopicOptions(retention=Retention.forever())
    )

    assert info.retention.is_forever


def test_create_twice(client: Client) -> None:
    client.admin.topics.create("py-topics-twice")

    with pytest.raises(ServerError) as caught:
        client.admin.topics.create("py-topics-twice")

    assert caught.value.code is ErrorCode.TOPIC_EXISTS
    assert not caught.value.retryable


def test_create_in_a_new_group_and_drop_it_with_the_topic(client: Client) -> None:
    topics = client.admin.topics

    info = topics.create("py-topics-grouped", TopicOptions(new_group="py-group-1"))

    assert info.group == "py-group-1"
    assert topics.preview_delete("py-topics-grouped").dropped_group == "py-group-1"
    assert topics.delete("py-topics-grouped").dropped_group == "py-group-1"


def test_a_name_the_library_refuses(client: Client) -> None:
    # librr_client knows the server's rule for names, so the request is not sent.
    with pytest.raises(InvalidArgumentError):
        client.admin.topics.create("py topics/space")


def test_a_setting_the_server_refuses(client: Client) -> None:
    with pytest.raises(ServerError) as caught:
        client.admin.topics.create("py-topics-small", TopicOptions(segment_bytes=1 << 20))

    assert caught.value.code is ErrorCode.BAD_REQUEST
    assert client.admin.topics.get("py-topics-small") is None


def test_get_a_missing_topic(client: Client) -> None:
    assert client.admin.topics.get("py-topics-missing") is None


def test_list(client: Client, rrd: LocalRrd) -> None:
    topics = client.admin.topics
    created = [topics.create(f"py-topics-list-{i}") for i in range(3)]

    assert topics.list("py-topics-list-*") == created
    assert topics.list("py-topics-list-1") == [created[1]]
    assert set(created) <= set(topics.list())
    assert topics.list("py-topics-list-*", node=rrd.address) == created
    assert topics.list("py-topics-none-*") == []


def test_update(client: Client) -> None:
    topics = client.admin.topics
    info = topics.create("py-topics-update", TopicOptions(retention=timedelta(days=7)))
    bigger = info.segment_bytes * 2
    change = TopicChange(info, retention=Retention.forever(), segment_bytes=bigger)

    preview = topics.preview_update(change)
    assert preview.changed == {TopicSetting.RETENTION, TopicSetting.SEGMENT_BYTES}
    assert preview.reductions == frozenset()
    assert topics.get("py-topics-update") == info

    impact = topics.update(change)

    assert impact.topic_id == info.id
    assert impact.settings_version == info.settings_version + 1
    assert impact.changed == {TopicSetting.RETENTION, TopicSetting.SEGMENT_BYTES}
    assert impact.old_retention == Retention.of(timedelta(days=7))
    assert impact.new_retention.is_forever
    assert (impact.old_segment_bytes, impact.new_segment_bytes) == (info.segment_bytes, bigger)
    assert impact.measured
    after = topics.get("py-topics-update")
    assert after is not None
    assert after.retention.is_forever
    assert after.settings_version == impact.settings_version

    # The change was based on the version before.
    with pytest.raises(StaleVersionError) as caught:
        topics.update(change)

    assert caught.value.code is ErrorCode.TOPIC_VERSION
    assert caught.value.retryable


def test_a_reduction_needs_confirming(client: Client) -> None:
    topics = client.admin.topics
    info = topics.create("py-topics-reduce", TopicOptions(max_message_bytes=4096))
    cut = TopicChange(info, max_message_bytes=1024)

    with pytest.raises(ServerError) as caught:
        topics.update(cut)

    assert caught.value.code is ErrorCode.CONFIRM_REQUIRED

    impact = topics.update(TopicChange(info, max_message_bytes=1024, confirm_reduction=True))

    assert impact.reductions == {TopicSetting.MAX_MESSAGE_BYTES}
    assert (impact.old_max_message_bytes, impact.new_max_message_bytes) == (4096, 1024)


def test_delete(client: Client) -> None:
    topics = client.admin.topics
    info = topics.create("py-topics-delete")

    preview = topics.preview_delete("py-topics-delete")
    assert preview.topic_id == info.id
    assert preview.dropped_group is None
    assert topics.get("py-topics-delete") is not None

    impact = topics.delete("py-topics-delete")

    assert impact.topic_id == info.id
    assert impact.partitions == info.partitions
    assert topics.get("py-topics-delete") is None

    with pytest.raises(ServerError) as caught:
        topics.delete("py-topics-delete")

    assert caught.value.code is ErrorCode.UNKNOWN_TOPIC
