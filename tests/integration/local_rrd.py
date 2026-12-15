"""A Ratchet server process (rrd) from a local server build, for the integration tests.

As LocalRrd of the Java SDK (ratchet-test): not a container, but the rrd and rr_certgen of a server
built on this machine, on a free port of 127.0.0.1, in a folder of its own. A standalone server
makes its own CAs (as the server install does), a node certificate and three client certificates:
client_tls (CLIENT_ID, the bootstrap admin), peer_tls (PEER_ID, trusted, with no rights until
granted) and stranger_tls (from a CA the server does not trust). Its rr.conf sets every path, so
nothing of an installed server is read or written.

The build folder holds rrd, tools/rr_certgen, src/cli/rr_topic, src/cli/rr_acl and the rr_protobuf
extension (src/extension/rr_protobuf/rr_protobuf.so), which a server loads with
protobuf_settings(build). The openssl
program comes from the PATH. The tools link librr_client with the absolute path of the folder they
were built in, so the programs run with the build's src/client first on the loader path: a build
that was moved, as CI unpacks one, still runs, and with the library under test.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import IO

from ratchetrelay import NodeAddress, TlsConfig

CLIENT_ID = "spiffe://example.org/sdk/test"
PEER_ID = "spiffe://example.org/sdk/peer"
DOMAIN = "example.org"
SERVER_IDENTITY = f"spiffe://{DOMAIN}/node/*"
READY_TIMEOUT = 20.0
STOP_TIMEOUT = 15.0
COMMAND_TIMEOUT = 30.0

# The files of the build folder each server needs: rr_certgen is a script that configure writes.
TOOLS = ("rrd", "tools/rr_certgen", "src/cli/rr_topic", "src/cli/rr_acl")
# The server's protobuf extension, the one extension every build has. It reports the name
# PROTOBUF_EXTENSION.
PROTOBUF_MODULE = "src/extension/rr_protobuf/rr_protobuf.so"
PROTOBUF_EXTENSION = "rr_protobuf"


def missing_tools(build: Path) -> list[Path]:
    """The files of TOOLS that are not in the build folder or cannot be run, and the protobuf
    extension when it is missing."""
    missing = [build / tool for tool in TOOLS if not os.access(build / tool, os.X_OK)]

    if not (build / PROTOBUF_MODULE).is_file():
        missing.append(build / PROTOBUF_MODULE)

    return missing


def protobuf_settings(build: Path) -> dict[str, dict[str, str]]:
    """The rr.conf settings that load the protobuf extension at startup."""
    return {"extensions": {"extension": str((build / PROTOBUF_MODULE).resolve())}}


def free_port() -> int:
    """A port of 127.0.0.1 that nothing listens on now."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


def _environment(build: Path) -> dict[str, str]:
    """The environment of the server programs: the build's librr_client first on the loader path."""
    variable = "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"
    env = dict(os.environ)
    env[variable] = os.pathsep.join(
        p for p in (os.fspath(build / "src" / "client"), env.get(variable)) if p
    )
    return env


def _run(cwd: Path, env: Mapping[str, str], *command: str | os.PathLike[str]) -> str:
    done = subprocess.run(
        [os.fspath(c) for c in command],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        timeout=COMMAND_TIMEOUT,
        check=False,
    )

    if done.returncode != 0:
        line = " ".join(os.fspath(c) for c in command)
        raise RuntimeError(f"{line} failed with {done.returncode}:\n{done.stdout}")

    return done.stdout


class LocalRrd:
    """A standalone rrd in ``root``, started and ready when the constructor returns."""

    def __init__(
        self,
        build: Path,
        root: Path,
        settings: Mapping[str, Mapping[str, str]] | None = None,
    ) -> None:
        self.build = build
        self.root = root
        self._env = _environment(build)
        self.port = free_port()
        self._log = root / "data" / "rrd.log"
        self._out: IO[bytes] | None = None
        self._process: subprocess.Popen[bytes] | None = None
        self._prepare(settings or {})
        self._launch()

    @property
    def address(self) -> NodeAddress:
        """The address clients dial, on 127.0.0.1."""
        return NodeAddress("127.0.0.1", self.port)

    @property
    def node_id(self) -> str:
        """The node identity in the server certificate."""
        return f"spiffe://{DOMAIN}/node/127.0.0.1:{self.port}"

    def client_tls(self) -> TlsConfig:
        """The TLS files of CLIENT_ID, the bootstrap admin."""
        return self._tls("client")

    def peer_tls(self) -> TlsConfig:
        """The TLS files of PEER_ID, trusted, with no rights until a rule grants them."""
        return self._tls("peer")

    def stranger_tls(self) -> TlsConfig:
        """A client certificate from a CA the server does not trust: the server refuses it."""
        return self._tls("stranger")

    def _tls(self, name: str) -> TlsConfig:
        client = self.root / "client"
        return TlsConfig(client / f"{name}.crt", client / f"{name}.key", client / "server-ca.crt")

    @property
    def alive(self) -> bool:
        return self._process is not None and self._process.poll() is None

    def log(self) -> str:
        """The server log and its output so far, for a failure message."""
        parts = []

        for path in (self._log, self.root / "rrd.out"):
            try:
                parts.append(path.read_text(encoding="utf-8", errors="replace"))
            except OSError as e:
                parts.append(f"(cannot read {path}: {e})")

        return "\n".join(parts)

    def create_topic(self, name: str) -> None:
        """Create a topic with the server defaults, through rr_topic as CLIENT_ID."""
        _run(
            self.root,
            self._env,
            self.build / "src/cli/rr_topic",
            "create-topic",
            *self._cli(),
            name,
        )

    def grant(self, principal: str, rule: str) -> None:
        """Give a principal a rule, such as ``py-*:all``, through rr_acl as CLIENT_ID."""
        _run(
            self.root,
            self._env,
            self.build / "src/cli/rr_acl",
            "create-principal",
            *self._cli(),
            f"--grant={rule}",
            principal,
        )

    def _cli(self) -> list[str]:
        client = self.root / "client"
        return [
            "--host=127.0.0.1",
            f"--port={self.port}",
            f"--cert={client / 'client.crt'}",
            f"--key={client / 'client.key'}",
            f"--ca={client / 'server-ca.crt'}",
            f"--server-id={SERVER_IDENTITY}",
        ]

    def stop(self) -> None:
        """Stop the server with SIGTERM and keep its folder, for restart()."""
        process, self._process = self._process, None

        if process is not None:
            process.terminate()

            try:
                process.wait(STOP_TIMEOUT)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(5)

        if self._out is not None:
            self._out.close()
            self._out = None

    def restart(self) -> None:
        """Start a stopped server again on the same port, with the same data."""
        if self.alive:
            raise RuntimeError("the server is running")

        self._launch()

    def close(self) -> None:
        """Stop the server. Its folder stays, as pytest keeps its temporary folders."""
        self.stop()

    def __enter__(self) -> LocalRrd:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _prepare(self, settings: Mapping[str, Mapping[str, str]]) -> None:
        for folder in ("ca", "tls", "client", "data/extensions"):
            (self.root / folder).mkdir(parents=True, exist_ok=True)

        (self.root / "ca").chmod(0o700)
        self._make_ca("nodes-ca", 0)
        # pathlen 1, as the server's installer makes it: one intermediate CA may sign client
        # certificates below it.
        self._make_ca("clients-ca", 1)
        self._make_ca("other-clients-ca", 0)
        self._client_cert("client", "clients-ca", CLIENT_ID)
        self._client_cert("peer", "clients-ca", PEER_ID)
        self._client_cert("stranger", "other-clients-ca", f"spiffe://{DOMAIN}/sdk/stranger")
        _run(
            self.root,
            self._env,
            self.build / "tools/rr_certgen",
            "node",
            "--host=127.0.0.1",
            f"--port={self.port}",
            f"--domain={DOMAIN}",
            "--generate-key",
            "--name=node",
            f"--out-dir={self.root / 'tls'}",
            "--days=1",
            f"--ca-cert={self.root / 'tls' / 'nodes-ca.pem'}",
            f"--ca-key={self.root / 'ca' / 'nodes-ca.key'}",
        )
        self._write_conf(settings)

    def _make_ca(self, name: str, pathlen: int) -> None:
        key = self.root / "ca" / f"{name}.key"
        _run(
            self.root,
            self._env,
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-keyout",
            key,
            "-out",
            self.root / "tls" / f"{name}.pem",
            "-subj",
            f"/CN={name}",
            "-days",
            "2",
            "-addext",
            f"basicConstraints=critical,CA:TRUE,pathlen:{pathlen}",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
        key.chmod(0o600)

    def _client_cert(self, name: str, ca: str, spiffe_id: str) -> None:
        _run(
            self.root,
            self._env,
            self.build / "tools/rr_certgen",
            f"--spiffe-id={spiffe_id}",
            "--generate-key",
            f"--name={name}",
            f"--out-dir={self.root / 'client'}",
            "--days=1",
            f"--ca-cert={self.root / 'tls' / f'{ca}.pem'}",
            f"--ca-key={self.root / 'ca' / f'{ca}.key'}",
            f"--server-ca={self.root / 'tls' / 'nodes-ca.pem'}",
            "--force",
        )

    def _write_conf(self, extra: Mapping[str, Mapping[str, str]]) -> None:
        sections: dict[str, dict[str, str]] = {
            "server": {
                "server_role": "standalone",
                "listen_addr": "127.0.0.1",
                "listen_port": str(self.port),
                "tls_cert": str(self.root / "tls" / "node.crt"),
                "tls_key": str(self.root / "tls" / "node.key"),
                "tls_ca": str(self.root / "tls" / "clients-ca.pem"),
                "peer_tls_ca": str(self.root / "tls" / "nodes-ca.pem"),
                "pid_file": "",
            },
            "security": {
                "file_encryption_enabled": "false",
                "kek_path": "",
                "admin_principal": CLIENT_ID,
            },
            "resources": {"network_threads": "1", "writer_threads": "1", "pin_threads": "false"},
            "extensions": {"extension_path": "extensions"},
            # A file in the data folder: on stderr the INFO lines, the ready line among them, do
            # not appear.
            "logging": {"level": "info", "format": "text", "file": "rrd.log"},
        }

        for section, values in extra.items():
            sections.setdefault(section, {}).update(values)

        lines = []

        for section, values in sections.items():
            lines.append(f"[{section}]")
            lines.extend(f"{key} = {value}" for key, value in values.items())

        (self.root / "rr.conf").write_text("\n".join(lines) + "\n", encoding="utf-8")

    def _launch(self) -> None:
        """Start the process and wait for a ready line that was not in the log before."""
        before = self._log.stat().st_size if self._log.exists() else 0
        self._out = (self.root / "rrd.out").open("ab")
        # rrd takes "--config FILE" and "-D DIR" with a space.
        self._process = subprocess.Popen(
            [
                os.fspath(self.build / "rrd"),
                "--config",
                os.fspath(self.root / "rr.conf"),
                "-D",
                os.fspath(self.root / "data"),
            ],
            stdin=subprocess.DEVNULL,
            stdout=self._out,
            stderr=subprocess.STDOUT,
            env=self._env,
        )

        try:
            self._wait_ready(before)
        except BaseException:
            self.stop()
            raise

    def _wait_ready(self, before: int) -> None:
        deadline = time.monotonic() + READY_TIMEOUT

        while time.monotonic() < deadline:
            assert self._process is not None
            code = self._process.poll()

            if code is not None:
                raise RuntimeError(f"rrd exited with {code}:\n{self.log()}")

            try:
                with self._log.open("rb") as f:
                    f.seek(before)
                    text = f.read().decode("utf-8", errors="replace")
            except FileNotFoundError:
                text = ""

            # Standalone: "Ratchet Relay Server (rrd) ready, standalone, ...".
            if "(rrd) ready" in text or "rrd ready" in text:
                return

            time.sleep(0.05)

        raise RuntimeError(f"rrd was not ready in {READY_TIMEOUT:g} s:\n{self.log()}")
