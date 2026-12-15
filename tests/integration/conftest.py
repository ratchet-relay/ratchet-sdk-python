"""The server build, a local rrd and clients of it, for the integration tests.

Without RATCHET_SERVER_BUILD the tests are skipped; with RATCHET_TESTS_STRICT=1 they fail. The SDK
loads librr_client from that build, so the library and the server match, unless
RATCHET_LIBRR_CLIENT names another file.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest

from ratchetrelay import Client
from ratchetrelay._native.library import ENV_LIBRARY
from tests.integration.local_rrd import CLIENT_ID, SERVER_IDENTITY, LocalRrd, missing_tools
from tests.support import ENV_SERVER_BUILD, server_build, unavailable

# Every topic the tests use starts with this; CLIENT_ID may publish to all of them.
TOPIC_PREFIX = "py-"
TOPIC = "py-test"


def _library_file(build: Path) -> Path:
    name = "librr_client.dylib" if sys.platform == "darwin" else "librr_client.so"
    return build / "src" / "client" / name


@pytest.fixture(scope="session")
def build() -> Path:
    """The server build folder, after checking that it has what the tests run."""
    folder = server_build()

    if folder is None:
        unavailable(f"no server build: set {ENV_SERVER_BUILD} to a ratchet-server build folder")

    library = _library_file(folder)
    missing = missing_tools(folder)

    if not library.is_file():
        missing.append(library)

    if missing:
        unavailable(
            f"{ENV_SERVER_BUILD} lacks " + ", ".join(str(m) for m in missing) + ": build the "
            "targets rrd, rr_client, rr_topic and rr_acl, and the file "
            "src/extension/rr_protobuf/rr_protobuf.so"
        )

    os.environ.setdefault(ENV_LIBRARY, str(library))
    return folder


def start_rrd(
    build: Path, root: Path, settings: Mapping[str, Mapping[str, str]] | None = None
) -> LocalRrd:
    """A standalone rrd where CLIENT_ID may do anything on the topics of TOPIC_PREFIX."""
    rrd = LocalRrd(build, root, settings)

    try:
        rrd.grant(CLIENT_ID, f"{TOPIC_PREFIX}*:all")
    except BaseException:
        rrd.close()
        raise

    return rrd


@pytest.fixture(scope="module")
def rrd(build: Path, tmp_path_factory: pytest.TempPathFactory) -> Iterator[LocalRrd]:
    """A running rrd, shared by the tests of a module, with the topic TOPIC."""
    with start_rrd(build, tmp_path_factory.mktemp("rrd")) as server:
        server.create_topic(TOPIC)
        yield server


@pytest.fixture
def client(rrd: LocalRrd) -> Iterator[Client]:
    """A client of rrd as CLIENT_ID."""
    with Client(rrd.address, rrd.client_tls(), SERVER_IDENTITY) as c:
        yield c
