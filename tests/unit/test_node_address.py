"""NodeAddress parsing and checks."""

from __future__ import annotations

import pytest

from ratchetrelay import NodeAddress


@pytest.mark.parametrize(
    ("text", "host", "port"),
    [
        ("rr1.example.org:7443", "rr1.example.org", 7443),
        ("127.0.0.1:1", "127.0.0.1", 1),
        ("[::1]:65535", "::1", 65535),
        ("[fe80::1%en0]:7443", "fe80::1%en0", 7443),
    ],
)
def test_parse(text: str, host: str, port: int) -> None:
    node = NodeAddress.parse(text)
    assert node == NodeAddress(host, port)
    assert str(node) == text


@pytest.mark.parametrize(
    "text",
    [
        "rr1.example.org",
        "rr1.example.org:",
        ":7443",
        "::1:7443",
        "[::1]7443",
        "[::1",
        "host:port",
        "host:-1",
        "host:0",
        "host:65536",
        "host: 7443",
    ],
)
def test_parse_refuses(text: str) -> None:
    with pytest.raises(ValueError):
        NodeAddress.parse(text)


def test_a_host_is_at_most_253_bytes() -> None:
    NodeAddress("a" * 253, 1)

    with pytest.raises(ValueError):
        NodeAddress("a" * 254, 1)


def test_a_host_has_no_nul() -> None:
    with pytest.raises(ValueError):
        NodeAddress("a\0b", 1)


@pytest.mark.parametrize("port", [True, 1.0, "7443"])
def test_a_port_is_an_int(port: object) -> None:
    with pytest.raises(TypeError):
        NodeAddress("host", port)  # type: ignore[arg-type]
