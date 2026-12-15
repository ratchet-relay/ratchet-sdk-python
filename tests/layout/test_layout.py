"""The structs and constants of _native/types.py against rr_client.h.

A C program compiled against the header prints the size of each struct that types.STRUCTS names,
the offset and size of each of its fields (by the names the Python struct gives them), and the value
of each RRC_ constant in types.py, of each status and of each server error code. A field that the C
struct does not have fails the compile.
"""

from __future__ import annotations

import ctypes
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from ratchetrelay._native import types as t
from ratchetrelay.errors import ErrorCode
from tests.support import include_dir, unavailable

HEADER = Path("ratchet") / "client" / "rr_client.h"
# The constants of types.py: every module-level RRC_ name.
CONSTANTS = {name: value for name, value in vars(t).items() if name.startswith("RRC_")}


def _program(header_text: str) -> str:
    lines = [
        "#include <stddef.h>",
        "#include <stdio.h>",
        '#include "ratchet/client/rr_client.h"',
        "",
        "int main(void)",
        "{",
    ]

    for c_name, struct in t.STRUCTS.items():
        lines.append(f'\tprintf("size {c_name} %zu\\n", sizeof({c_name}));')

        for field, *_ in struct._fields_:
            lines.append(
                f'\tprintf("field {c_name} {field} %zu %zu\\n", offsetof({c_name}, {field}), '
                f"sizeof((({c_name} *) 0)->{field}));"
            )

    names = set(CONSTANTS) | set(re.findall(r"\b(RRC_(?:ERR|SRV)_[A-Z_]+)\s*=", header_text))

    for name in sorted(names):
        lines.append(f'\tprintf("const {name} %lld\\n", (long long) {name});')

    lines += ["\treturn 0;", "}", ""]
    return "\n".join(lines)


@pytest.fixture(scope="module")
def measured(tmp_path_factory: pytest.TempPathFactory) -> dict[str, list[int]]:
    found = include_dir()

    if found is None:
        unavailable("no rr_client.h: set RATCHET_SERVER_BUILD or RATCHET_INCLUDE_DIR")

    folder, source = found
    header = folder / HEADER

    if not header.is_file():
        unavailable(f"no {HEADER} in {folder} (from {source})")

    compiler = os.environ.get("CC") or shutil.which("cc")

    if compiler is None:
        unavailable("no C compiler: set CC")

    work = tmp_path_factory.mktemp("layout")
    (work / "layout.c").write_text(_program(header.read_text(encoding="utf-8")))
    built = subprocess.run(
        [compiler, "-std=c11", "-Wall", "-Werror", "-I", str(folder), "-o", "layout", "layout.c"],
        cwd=work,
        capture_output=True,
        text=True,
        check=False,
    )
    assert built.returncode == 0, f"the layout program did not compile:\n{built.stderr}"
    ran = subprocess.run([str(work / "layout")], capture_output=True, text=True, check=True)
    values: dict[str, list[int]] = {}

    for line in ran.stdout.splitlines():
        kind, *rest = line.split()
        numbers = [w for w in rest if w.lstrip("-").isdigit()]
        names = [w for w in rest if not w.lstrip("-").isdigit()]
        values[" ".join([kind, *names])] = [int(n) for n in numbers]

    return values


@pytest.mark.parametrize("c_name", list(t.STRUCTS))
def test_struct_size(measured: dict[str, list[int]], c_name: str) -> None:
    assert ctypes.sizeof(t.STRUCTS[c_name]) == measured[f"size {c_name}"][0]


@pytest.mark.parametrize(
    ("c_name", "field"),
    [(c_name, f[0]) for c_name, struct in t.STRUCTS.items() for f in struct._fields_],
)
def test_field_offset_and_size(measured: dict[str, list[int]], c_name: str, field: str) -> None:
    descriptor = getattr(t.STRUCTS[c_name], field)
    assert [descriptor.offset, descriptor.size] == measured[f"field {c_name} {field}"]


@pytest.mark.parametrize("name", sorted(CONSTANTS))
def test_constant(measured: dict[str, list[int]], name: str) -> None:
    # The program prints each value as a long long, so UINT64_MAX comes out as -1: compare the
    # 64-bit patterns.
    assert CONSTANTS[name] % 2**64 == measured[f"const {name}"][0] % 2**64


def test_every_status_is_known(measured: dict[str, list[int]]) -> None:
    header = {k.split()[1]: v[0] for k, v in measured.items() if k.startswith("const RRC_ERR_")}
    assert header == {k: v for k, v in CONSTANTS.items() if k.startswith("RRC_ERR_")}


def test_every_server_error_is_an_error_code(measured: dict[str, list[int]]) -> None:
    header = {
        k.split()[1].removeprefix("RRC_SRV_"): v[0]
        for k, v in measured.items()
        if k.startswith("const RRC_SRV_") and k != "const RRC_SRV_NONE"
    }
    assert header == {code.name: code.value for code in ErrorCode}
