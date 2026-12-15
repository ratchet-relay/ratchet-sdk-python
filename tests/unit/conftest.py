"""The fixtures of the unit tests: a fake librr_client and TLS files."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from ratchetrelay import TlsConfig
from ratchetrelay._native import library
from tests.unit.fake_native import FakeNative


@pytest.fixture
def tls(tmp_path: Path) -> TlsConfig:
    for name in ("client.pem", "client.key", "ca.pem"):
        (tmp_path / name).write_text("x")

    return TlsConfig(tmp_path / "client.pem", tmp_path / "client.key", tmp_path / "ca.pem")


@pytest.fixture
def native(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeNative]:
    fake = FakeNative()
    monkeypatch.setattr(library, "load", lambda: fake)
    yield fake


@pytest.fixture
def no_library(monkeypatch: pytest.MonkeyPatch) -> None:
    def load() -> None:
        raise AssertionError("the library was loaded before the arguments were checked")

    monkeypatch.setattr(library, "load", load)
