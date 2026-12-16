"""Extension changes and samples of client.admin.topics, against an rrd that loads rr_protobuf."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from ratchetrelay import (
    Client,
    ErrorCode,
    ExtensionChange,
    MessageId,
    OutgoingMessage,
    ServerError,
    StaleVersionError,
    TopicOptions,
)
from tests.integration.conftest import start_rrd
from tests.integration.local_rrd import (
    PROTOBUF_EXTENSION,
    SERVER_IDENTITY,
    LocalRrd,
    protobuf_settings,
)

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def rrd(build: Path, tmp_path_factory: pytest.TempPathFactory) -> Iterator[LocalRrd]:
    """A running rrd that loads the protobuf extension."""
    with start_rrd(build, tmp_path_factory.mktemp("rrd"), protobuf_settings(build)) as server:
        yield server


@pytest.fixture
def client(rrd: LocalRrd) -> Iterator[Client]:
    with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY) as c:
        yield c


def test_create_with_an_extension(client: Client) -> None:
    info = client.admin.topics.create(
        "py-ext-create", TopicOptions(extensions=[PROTOBUF_EXTENSION])
    )

    assert info.extensions == (PROTOBUF_EXTENSION,)


def test_enable_and_disable(client: Client) -> None:
    topics = client.admin.topics
    info = topics.create("py-ext-change")
    enable = ExtensionChange(info, enable=[PROTOBUF_EXTENSION])

    preview = topics.preview_extensions(enable)
    assert preview.extension_version == info.extension_version
    assert topics.get("py-ext-change") == info

    impact = topics.change_extensions(enable)

    assert (impact.extension_version, impact.added, impact.removed, impact.enabled) == (
        info.extension_version + 1,
        1,
        0,
        1,
    )
    enabled = topics.get("py-ext-change")
    assert enabled is not None
    assert enabled.extensions == (PROTOBUF_EXTENSION,)
    assert enabled.extension_version == impact.extension_version

    # The change was based on the version before.
    with pytest.raises(StaleVersionError) as caught:
        topics.change_extensions(enable)

    assert caught.value.code is ErrorCode.TOPIC_VERSION

    impact = topics.change_extensions(ExtensionChange(enabled, disable=[PROTOBUF_EXTENSION]))

    assert (impact.added, impact.removed, impact.enabled) == (0, 1, 0)
    disabled = topics.get("py-ext-change")
    assert disabled is not None
    assert disabled.extensions == ()


def test_an_extension_no_node_has(client: Client) -> None:
    info = client.admin.topics.create("py-ext-missing")

    with pytest.raises(ServerError) as caught:
        client.admin.topics.change_extensions(ExtensionChange(info, enable=["py_no_such_ext"]))

    assert caught.value.code is ErrorCode.EXT_MISSING


def test_sample(client: Client) -> None:
    topics = client.admin.topics
    topics.create("py-ext-sample")
    assert topics.sample("py-ext-sample") is None

    before = datetime.now(timezone.utc) - timedelta(seconds=5)
    message = OutgoingMessage(MessageId.random(), b"x" * 300)
    client.send("py-ext-sample", message)

    sampled = topics.sample("py-ext-sample")

    assert sampled is not None
    assert sampled.message_id == message.id
    assert (sampled.value, sampled.value_size) == (message.value, 300)
    assert sampled.schema_version == 0
    assert sampled.sequence >= 1
    assert before <= sampled.commit_time <= datetime.now(timezone.utc) + timedelta(seconds=5)

    small = topics.sample("py-ext-sample", budget_bytes=100)

    assert small is not None
    assert (small.value, small.value_size) == (None, 300)


def test_sample_of_a_missing_topic(client: Client) -> None:
    with pytest.raises(ServerError) as caught:
        client.admin.topics.sample("py-ext-no-such-topic")

    assert caught.value.code is ErrorCode.UNKNOWN_TOPIC
