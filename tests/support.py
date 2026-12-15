"""What the layout and integration tests need from the machine, and what they do without it.

Without a server build the tests that need one are skipped. With RATCHET_TESTS_STRICT=1, as in CI,
they fail instead: a run that tested nothing must not pass.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import NoReturn

import pytest

ENV_STRICT = "RATCHET_TESTS_STRICT"
ENV_SERVER_BUILD = "RATCHET_SERVER_BUILD"
ENV_INCLUDE_DIR = "RATCHET_INCLUDE_DIR"


def unavailable(reason: str) -> NoReturn:
    """Skip the test, or fail it in a strict run."""
    if os.environ.get(ENV_STRICT) == "1":
        pytest.fail(f"{reason} ({ENV_STRICT}=1)", pytrace=False)

    pytest.skip(reason)


def server_build() -> Path | None:
    """The build folder of a ratchet-server checkout, from RATCHET_SERVER_BUILD."""
    value = os.environ.get(ENV_SERVER_BUILD)
    return Path(value) if value else None


def server_source(build: Path) -> Path | None:
    """The source folder a CMake build folder was configured from."""
    try:
        cache = (build / "CMakeCache.txt").read_text(encoding="utf-8")
    except OSError:
        return None

    for line in cache.splitlines():
        if line.startswith("CMAKE_HOME_DIRECTORY:"):
            return Path(line.split("=", 1)[1])

    return None


def include_dir() -> tuple[Path, str] | None:
    """The folder that holds ratchet/client/rr_client.h, and where it came from."""
    explicit = os.environ.get(ENV_INCLUDE_DIR)

    if explicit:
        return Path(explicit), ENV_INCLUDE_DIR

    build = server_build()

    if build is not None:
        source = server_source(build)

        if source is not None:
            return source / "include", f"the source of {ENV_SERVER_BUILD}"

    tool = shutil.which("pkg-config")

    if tool is not None:
        done = subprocess.run(
            [tool, "--variable=includedir", "librr_client"],
            capture_output=True,
            text=True,
            check=False,
        )

        if done.returncode == 0 and done.stdout.strip():
            return Path(done.stdout.strip()), "pkg-config"

    return None
