"""The fixtures of the unit tests: a fake librr_client, TLS files and a test clock."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from ratchetrelay import TlsConfig
from ratchetrelay._impl import subscription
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


class Clock:
    """A test clock: sleeping and waiting in the fake library move it."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def wait(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock(native: FakeNative, monkeypatch: pytest.MonkeyPatch) -> Clock:
    c = Clock()
    monkeypatch.setattr(subscription, "_clock", c)
    monkeypatch.setattr(subscription, "_sleep", c.sleep)
    monkeypatch.setattr(subscription, "_jitter", lambda: 0.0)
    native.waited = c.wait
    return c
