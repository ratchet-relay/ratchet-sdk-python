"""MessageId, OutgoingMessage and the from_parts vectors shared with the Java SDK."""

from __future__ import annotations

import json
import pickle
import uuid
from pathlib import Path

import pytest

from ratchetrelay import MessageId, OutgoingMessage

VECTORS = Path(__file__).parent.parent / "data" / "message-id-vectors.txt"


def _vectors() -> list[tuple[str, list[str]]]:
    cases = []

    for line in VECTORS.read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#"):
            expected, parts = line.split(" ", 1)
            cases.append((expected, json.loads(parts)))

    return cases


@pytest.mark.parametrize(("expected", "parts"), _vectors())
def test_from_parts_matches_the_shared_vectors(expected: str, parts: list[str]) -> None:
    assert str(MessageId.from_parts(*parts)) == expected


def test_from_parts_makes_a_version_8_uuid() -> None:
    value = MessageId.from_parts("order", "1234").uuid
    assert value.version == 8
    assert value.variant == uuid.RFC_4122


def test_from_parts_writes_a_lone_surrogate_as_a_question_mark() -> None:
    assert MessageId.from_parts("a\ud800b") == MessageId.from_parts("a?b")


def test_from_parts_needs_a_part() -> None:
    with pytest.raises(ValueError):
        MessageId.from_parts()


def test_from_parts_takes_only_text() -> None:
    with pytest.raises(TypeError):
        MessageId.from_parts("a", 1)  # type: ignore[arg-type]


def test_random_ids_differ_and_are_version_4() -> None:
    first, second = MessageId.random(), MessageId.random()
    assert first != second
    assert first.uuid.version == 4


def test_bytes_and_uuid_round_trip() -> None:
    value = uuid.UUID("3cca6d6f-a614-8975-9972-76c8a4f45345")
    from_uuid = MessageId.from_uuid(value)
    assert from_uuid.uuid == value
    assert from_uuid.bytes == value.bytes
    assert MessageId.from_bytes(value.bytes) == from_uuid
    assert str(from_uuid) == str(value)
    assert repr(from_uuid) == f"MessageId('{value}')"


@pytest.mark.parametrize("raw", [b"", b"\x01" * 15, b"\x01" * 17])
def test_an_id_has_sixteen_bytes(raw: bytes) -> None:
    with pytest.raises(ValueError, match="16 bytes"):
        MessageId.from_bytes(raw)


def test_an_id_is_not_all_zeros() -> None:
    with pytest.raises(ValueError, match="zeros"):
        MessageId.from_uuid(uuid.UUID(int=0))


def test_an_id_is_made_from_bytes_only() -> None:
    with pytest.raises(TypeError):
        MessageId.from_bytes(bytearray(b"\x01" * 16))  # type: ignore[arg-type]


def test_an_id_cannot_be_changed() -> None:
    message_id = MessageId.random()

    with pytest.raises(AttributeError):
        message_id._raw = b"\x01" * 16


def test_equal_ids_hash_alike_and_pickle() -> None:
    message_id = MessageId.from_parts("x")
    copy = MessageId.from_bytes(message_id.bytes)
    assert {message_id: 1}[copy] == 1
    assert pickle.loads(pickle.dumps(message_id)) == message_id
    assert message_id != message_id.bytes


def test_message_checks_its_fields() -> None:
    message = OutgoingMessage(MessageId.random(), b"value")
    assert message.value == b"value"

    with pytest.raises(TypeError):
        OutgoingMessage(message.id.bytes, b"value")  # type: ignore[arg-type]

    with pytest.raises(TypeError):
        OutgoingMessage(message.id, "value")  # type: ignore[arg-type]
