# Contributing

Contributions are welcome through pull requests to `main`. Nobody pushes to `main` directly.

## License of contributions

The Python SDK is licensed under the Apache License, version 2.0 (`LICENSE`). There is no separate
agreement to sign: as section 5 of that license says, what you submit is licensed under it too.
You keep the copyright in your work.

## Issues

Report a bug or a feature request through the issue forms. Report a security problem privately,
through
[the security report form](https://github.com/ratchet-relay/ratchet-sdk-python/security/advisories/new),
never in a public issue.

## Checks

Every pull request runs ruff, mypy and the unit tests on each supported Python version. The layout
and integration tests run against a server and a `librr_client` built from the commit in
`.github/ratchet-server.ref`; there a skipped test fails the run. CI also checks that the SDK has
dealt with every client change the server lists in `CLIENT-CHANGES.md`.

## Before you open a pull request

- Discuss a new public class, function or module in an issue first. A change to the wire protocol
  or to `librr_client` starts in [ratchet-server](https://github.com/ratchet-relay/ratchet-server):
  the SDK calls `librr_client` and never speaks the protocol itself.
- Follow the code rules in `CLAUDE.md` ("Code rules").
- Set up and run the checks:

  ```sh
  python3 -m venv .venv
  .venv/bin/pip install -e . --group dev
  .venv/bin/ruff check && .venv/bin/ruff format --check && .venv/bin/mypy
  .venv/bin/pytest
  ```

- Run the layout and integration tests against a built server, as the README describes
  ("Development"). Without one they are skipped, which CI does not accept.
- Keep the SDK free of runtime dependencies.
- Add tests for what you change, including its failure cases.
- Keep a pull request to one change.
