"""The values of admin.topics: their checks, before anything is sent."""

from __future__ import annotations

from datetime import timedelta

import pytest

from ratchetrelay import (
    Encryption,
    ExtensionChange,
    Retention,
    TopicChange,
    TopicInfo,
    TopicOptions,
    TopicSetting,
)
from ratchetrelay.admin import topic_name, topic_pattern


def _info(**fields: object) -> TopicInfo:
    values: dict[str, object] = {
        "name": "orders",
        "id": 1,
        "group": "default",
        "partitions": 1,
        "max_message_bytes": 1024,
        "segment_bytes": 4096,
        "retention": Retention.forever(),
        "message_count": 0,
        "encrypted": False,
        "settings_version": 3,
        "extension_version": 1,
    }
    values.update(fields)
    return TopicInfo(**values)  # type: ignore[arg-type]


def test_retention_kinds() -> None:
    day = Retention.of(timedelta(days=1))
    assert day.period == timedelta(days=1)
    assert not day.is_forever
    assert not day.is_server_default
    assert Retention.forever().is_forever
    assert Retention.forever().period is None
    assert Retention.server_default().is_server_default
    assert not Retention.forever().is_server_default
    assert Retention.of(timedelta(seconds=1)) == Retention(timedelta(seconds=1))


@pytest.mark.parametrize(
    ("make", "error"),
    [
        (lambda: Retention.of(timedelta(microseconds=999)), ValueError),
        (lambda: Retention.of(timedelta(0)), ValueError),
        (lambda: Retention.of(timedelta(seconds=-1)), ValueError),
        (lambda: Retention(timedelta(seconds=1), True), ValueError),
        (lambda: Retention.of(60), TypeError),  # type: ignore[arg-type]
        (lambda: Retention(None, 1), TypeError),  # type: ignore[arg-type]
    ],
)
def test_retention_refuses(make: object, error: type[Exception]) -> None:
    with pytest.raises(error):
        make()  # type: ignore[operator]


def test_options_defaults() -> None:
    options = TopicOptions()
    assert options.partitions is None
    assert options.retention is None
    assert options.encryption is Encryption.SERVER_DEFAULT
    assert options.extensions == ()


def test_options_take_a_bare_timedelta_and_a_list_of_extensions() -> None:
    names = ["a", "b"]
    options = TopicOptions(retention=timedelta(hours=2), extensions=names)
    assert options.retention == Retention.of(timedelta(hours=2))
    assert options.extensions == ("a", "b")
    names.append("c")
    assert options.extensions == ("a", "b")


@pytest.mark.parametrize(
    ("fields", "error"),
    [
        ({"partitions": 0}, ValueError),
        ({"partitions": 2**32}, ValueError),
        ({"partitions": True}, TypeError),
        ({"partitions": 1.0}, TypeError),
        ({"max_message_bytes": 0}, ValueError),
        ({"max_message_bytes": 2**32}, ValueError),
        ({"segment_bytes": 0}, ValueError),
        ({"segment_bytes": 2**64}, ValueError),
        ({"retention": 60}, TypeError),
        ({"encryption": 1}, TypeError),
        ({"group": "g", "new_group": "h"}, ValueError),
        ({"group": ""}, ValueError),
        ({"new_group": "x" * 256}, ValueError),
        ({"group": 3}, TypeError),
        ({"extensions": "protobuf"}, TypeError),
        ({"extensions": [f"e{i}" for i in range(9)]}, ValueError),
        ({"extensions": ["x" * 64]}, ValueError),
        ({"extensions": [""]}, ValueError),
        ({"extensions": [b"protobuf"]}, TypeError),
    ],
)
def test_options_refuse(fields: dict[str, object], error: type[Exception]) -> None:
    with pytest.raises(error):
        TopicOptions(**fields)  # type: ignore[arg-type]


def test_options_take_eight_extensions_and_long_names() -> None:
    options = TopicOptions(
        extensions=[f"e{i}" for i in range(8)], group="g" * 255, partitions=2**32 - 1
    )
    assert len(options.extensions) == 8


def test_change_normalizes_the_retention() -> None:
    change = TopicChange(_info(), retention=timedelta(days=7), confirm_reduction=True)
    assert change.retention == Retention.of(timedelta(days=7))
    assert TopicChange(_info(), retention=Retention.forever()).retention == Retention.forever()


@pytest.mark.parametrize(
    ("fields", "error"),
    [
        ({}, ValueError),
        ({"retention": Retention.server_default()}, ValueError),
        ({"retention": "7d"}, TypeError),
        ({"max_message_bytes": 0}, ValueError),
        ({"max_message_bytes": 2**32}, ValueError),
        ({"segment_bytes": -1}, ValueError),
        ({"segment_bytes": 1, "confirm_reduction": 1}, TypeError),
    ],
)
def test_change_refuses(fields: dict[str, object], error: type[Exception]) -> None:
    with pytest.raises(error):
        TopicChange(_info(), **fields)  # type: ignore[arg-type]


def test_change_needs_a_topic_info() -> None:
    with pytest.raises(TypeError):
        TopicChange("orders", segment_bytes=1)  # type: ignore[arg-type]


def test_topic_info_checks_its_fields() -> None:
    with pytest.raises(ValueError):
        _info(name="")

    with pytest.raises(ValueError):
        _info(settings_version=0)

    with pytest.raises(TypeError):
        _info(retention=timedelta(days=1))


def test_topic_setting_bits() -> None:
    assert TopicSetting._of_bits(0) == frozenset()
    assert TopicSetting._of_bits(5) == {TopicSetting.RETENTION, TopicSetting.SEGMENT_BYTES}
    # A bit this SDK does not know is left out.
    assert TopicSetting._of_bits(2 | 64) == {TopicSetting.MAX_MESSAGE_BYTES}


@pytest.mark.parametrize("name", ["orders", "a.b-c_d", "x" * 255, "é"])
def test_topic_names(name: str) -> None:
    assert topic_name(name) == name.encode()


@pytest.mark.parametrize(
    ("name", "error"),
    [
        ("", ValueError),
        ("x" * 256, ValueError),
        ("é" * 128, ValueError),
        ("a\0b", ValueError),
        ("orders*", ValueError),
        ("*", ValueError),
        (b"orders", TypeError),
        (None, TypeError),
    ],
)
def test_topic_names_refused(name: object, error: type[Exception]) -> None:
    with pytest.raises(error):
        topic_name(name)


def test_topic_patterns() -> None:
    assert topic_pattern(None) == b""
    assert topic_pattern("orders") == b"orders"
    assert topic_pattern("ord*") == b"ord*"
    assert topic_pattern("*") == b"*"

    with pytest.raises(ValueError, match="only end"):
        topic_pattern("o*rders")

    with pytest.raises(ValueError):
        topic_pattern("")

    with pytest.raises(TypeError):
        topic_pattern(b"x")


def test_extension_change_normalizes_its_lists() -> None:
    names = ["a"]
    change = ExtensionChange(_info(), enable=names, disable=("b",))
    names.append("c")
    assert (change.enable, change.disable) == (("a",), ("b",))


@pytest.mark.parametrize(
    ("fields", "error"),
    [
        ({}, ValueError),
        ({"enable": ["a"], "disable": ["a"]}, ValueError),
        ({"enable": "a"}, TypeError),
        ({"disable": [f"e{i}" for i in range(9)]}, ValueError),
        ({"enable": ["x" * 64]}, ValueError),
        ({"enable": [1]}, TypeError),
    ],
)
def test_extension_change_refuses(fields: dict[str, object], error: type[Exception]) -> None:
    with pytest.raises(error):
        ExtensionChange(_info(), **fields)  # type: ignore[arg-type]


def test_extension_change_needs_a_topic_info() -> None:
    with pytest.raises(TypeError):
        ExtensionChange("orders", enable=["a"])  # type: ignore[arg-type]
