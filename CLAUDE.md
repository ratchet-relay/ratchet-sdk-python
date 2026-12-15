# Ratchet Python SDK

The Python client for Ratchet Relay (`~/projects/ratchet-relay/ratchet-server`). It wraps
`librr_client`, the server's C client library, through `ctypes`. The Java SDK
(`../ratchet-sdk-java`) and the PHP extension (`../ratchet-php-extension`) are the references for
concepts and names.

## Context files

Do not store context files in this repository. They are in `~/projects/claude-files/ratchet-sdk-python/`:
at the start of a session read `TODO.md` (the state of the work and what comes next) and `api.md`
(the approved API). Write new notes there. That folder is a git repository; the owner commits to it.

## Layout

- `src/ratchetrelay/`: the package. The public names are exported from `__init__.py`.
- `src/ratchetrelay/_native/`: everything that touches `librr_client`. `types.py` copies the
  structs and constants of `rr_client.h` by hand; `library.py` finds, loads and checks the library
  and declares each function's types; `errors.py` maps a C status to an exception. No other module
  imports `ctypes`.
- `tests/unit/`: no library, no server; a fake `Native` stands in for `librr_client`.
- `tests/layout/`: compiles a C program against `rr_client.h` and compares every struct size,
  offset and constant with `_native/types.py`.
- `tests/integration/`: a real `rrd` and `librr_client` from `RATCHET_SERVER_BUILD`.
- `.github/ratchet-server.ref`: the server commit CI builds and tests against. The "Bump
  ratchet-server" workflow moves it to the server's main in a pull request of its own, which merges
  by itself when CI passes.
  `.github/client-changes.reviewed`: the newest `CLIENT-CHANGES.md` entry the SDK has dealt with.

## Working rules

- The owner commits. Commit or push only when asked, and give one commit message per batch of work.
- One branch and one pull request per batch.
- Discuss before building. A new public class, function or module, or a change to `api.md`, is
  agreed with the owner first. Take the agreed option for anything already decided.
- Work in small slices that fit one session.
- What the SDK needs from `librr_client` and does not have is proposed as a ratchet-server issue
  labeled `enhancement`, never written into its `CLIENT-CHANGES.md`. Retries, node failover and
  routing stay in the SDK: `librr_client` answers each call once.

## Code rules

- Python 3.10 language level; tests run on 3.10 to 3.14. `from __future__ import annotations` in
  every module.
- One pure-Python wheel (`py3-none-any`) with no runtime dependencies. Dev tools are in the `dev`
  dependency group.
- Typed throughout: `mypy --strict` over `src` and `tests` passes. `Any` only at the `ctypes`
  boundary.
- Format and lint with ruff (`ruff format`, `ruff check`), 100 columns.
- A comment hugs its code: no blank line after a comment that stands on its own lines.
- Control structures (`if`, `for`, `while`, `try`, `with`) have a blank line before and after,
  except at the start or end of a block. An `if`/`elif`/`else` chain and `try`/`except`/`finally`
  are one structure each.
- Values are frozen dataclasses with `slots=True`, checked in `__post_init__`. `bytes` values are
  kept as given, never copied.
- Every error the SDK raises for a failed request is a `RatchetError`; a bad argument is
  `ValueError` or `TypeError`, raised before anything is sent and before the library is loaded.
  Each error has `retryable` (as in the Java SDK) and `not_taken` (from `rrc_not_taken`).
- Blocking API, safe from several threads: one lock per client, held for one call into
  `librr_client` and never during a retry wait. `ctypes` releases the GIL during each call.
- Every struct in `_native/types.py` matches `rr_client.h` field for field; the layout test checks
  it. A struct change in the header is followed in the same pull request that moves
  `.github/ratchet-server.ref`. `SUPPORTED_VERSION` in `_native/library.py` follows
  `RRC_VERSION_MAJOR` and `RRC_VERSION_MINOR`.
- Write American English everywhere.
