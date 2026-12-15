## What changed

<!-- What the change does and why. Name the issue it resolves, as "Fixes" followed by its number. -->

## How it was tested

<!-- The tests added or run, the Python versions, and the server commit the layout and integration tests ran against. -->

## Checklist

- [ ] Tests cover the change, including its failure cases, and the integration tests ran against a server, not skipped.
- [ ] `ruff check`, `ruff format --check` and `mypy` pass.
- [ ] The SDK still has no runtime dependencies.
- [ ] A struct or constant change in `rr_client.h` is copied into `_native/types.py`, and the layout test passes.
- [ ] A server change the SDK follows moves `.github/ratchet-server.ref` and `.github/client-changes.reviewed`.
- [ ] A new public class, function or module was agreed in an issue first.
