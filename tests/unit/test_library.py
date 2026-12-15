"""Finding and checking librr_client, without loading a real one."""

from __future__ import annotations

import ctypes
import ctypes.util
import shutil
import subprocess
import sys
from typing import Any

import pytest

from ratchetrelay._native import library
from ratchetrelay.errors import LibraryError


@pytest.fixture(autouse=True)
def _no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(library.ENV_LIBRARY, raising=False)


def test_unpack_version() -> None:
    assert library.unpack_version(0x00000001) == (0, 1)
    assert library.unpack_version(0x00020003) == (2, 3)


def test_only_the_written_for_version_is_supported() -> None:
    assert library.is_supported(library.SUPPORTED_VERSION)
    assert not library.is_supported((0, 2))
    assert not library.is_supported((1, 1))


def test_the_environment_variable_is_the_only_place(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(library.ENV_LIBRARY, "/opt/rr/librr_client.so")
    monkeypatch.setattr(ctypes.util, "find_library", lambda name: "never")
    assert library.candidates() == [(library.ENV_LIBRARY, "/opt/rr/librr_client.so")]


def test_search_order_without_duplicates(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(ctypes.util, "find_library", lambda name: "librr_client.so.0")
    monkeypatch.setattr(library, "_pkg_config_libdir", lambda: "/usr/lib64")
    assert library.candidates() == [
        ("system search", "librr_client.so.0"),
        ("pkg-config", "/usr/lib64/librr_client.so.0"),
        ("pkg-config", "/usr/lib64/librr_client.so"),
        ("loader default", "librr_client.so"),
    ]


def test_macos_file_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(ctypes.util, "find_library", lambda name: None)
    monkeypatch.setattr(library, "_pkg_config_libdir", lambda: "/opt/homebrew/lib")
    assert library.candidates() == [
        ("pkg-config", "/opt/homebrew/lib/librr_client.0.dylib"),
        ("pkg-config", "/opt/homebrew/lib/librr_client.dylib"),
        ("loader default", "librr_client.0.dylib"),
        ("loader default", "librr_client.dylib"),
    ]


def _completed(code: int, out: str) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess([], code, stdout=out, stderr="")


def test_pkg_config_libdir(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[list[str]] = []

    def run(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        calls.append(args)
        return _completed(0, "/usr/lib/x86_64-linux-gnu\n")

    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/pkg-config")
    monkeypatch.setattr(subprocess, "run", run)
    assert library._pkg_config_libdir() == "/usr/lib/x86_64-linux-gnu"
    assert calls == [["/usr/bin/pkg-config", "--variable=libdir", "librr_client"]]


@pytest.mark.parametrize("result", [_completed(1, ""), _completed(0, "  \n")])
def test_pkg_config_without_the_module(
    monkeypatch: pytest.MonkeyPatch, result: subprocess.CompletedProcess[str]
) -> None:
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/pkg-config")
    monkeypatch.setattr(subprocess, "run", lambda *a, **k: result)
    assert library._pkg_config_libdir() is None


def test_no_pkg_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(shutil, "which", lambda name: None)
    assert library._pkg_config_libdir() is None


def test_pkg_config_that_fails_to_run(monkeypatch: pytest.MonkeyPatch) -> None:
    def run(*args: Any, **kwargs: Any) -> None:
        raise subprocess.TimeoutExpired("pkg-config", 10)

    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/pkg-config")
    monkeypatch.setattr(subprocess, "run", run)
    assert library._pkg_config_libdir() is None


class _Fn:
    def __init__(self, value: int = 0) -> None:
        self.value = value

    def __call__(self, *args: Any) -> int:
        return self.value


class _FakeCdll:
    """Has every symbol, rrc_version answering version, unless version is None."""

    def __init__(self, version: int | None) -> None:
        self.version = version

    def __getattr__(self, name: str) -> _Fn:
        if name.startswith("_") or (name == "rrc_version" and self.version is None):
            raise AttributeError(name)

        return _Fn(self.version or 0)


def test_a_library_without_rrc_version_is_too_old() -> None:
    with pytest.raises(LibraryError, match="too old"):
        library.Native(_FakeCdll(None), "x")  # type: ignore[arg-type]


def test_a_library_of_another_version_is_refused() -> None:
    with pytest.raises(LibraryError, match=r"0\.2 is not supported"):
        library.Native(_FakeCdll(0x00000002), "x")  # type: ignore[arg-type]


def test_a_library_of_the_written_for_version_is_taken() -> None:
    major, minor = library.SUPPORTED_VERSION
    native = library.Native(_FakeCdll(major << 16 | minor), "x")  # type: ignore[arg-type]
    assert native.version == library.SUPPORTED_VERSION
    assert native.path == "x"


def test_load_lists_every_place_it_tried(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        library, "candidates", lambda: [("system search", "a.so"), ("loader default", "b.so")]
    )

    def cdll(path: str) -> Any:
        if path == "a.so":
            raise OSError("no such file")

        return _FakeCdll(0x00000002)

    monkeypatch.setattr(ctypes, "CDLL", cdll)

    with pytest.raises(LibraryError) as caught:
        library._load_first()

    text = str(caught.value)
    assert "a.so (system search): no such file" in text
    assert "b.so (loader default): librr_client 0.2 is not supported" in text
    assert library.ENV_LIBRARY in text


def test_load_takes_the_first_that_works(monkeypatch: pytest.MonkeyPatch) -> None:
    major, minor = library.SUPPORTED_VERSION
    monkeypatch.setattr(library, "candidates", lambda: [("a", "a.so"), ("b", "b.so")])
    opened: list[str] = []

    def cdll(path: str) -> Any:
        opened.append(path)
        return _FakeCdll(major << 16 | minor)

    monkeypatch.setattr(ctypes, "CDLL", cdll)
    assert library._load_first().path == "a.so"
    assert opened == ["a.so"]
