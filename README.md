# Ratchet Python SDK

[![CI](https://github.com/ratchet-relay/ratchet-sdk-python/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/ratchet-relay/ratchet-sdk-python/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)
[![Ratchet server compatibility](https://github.com/ratchet-relay/ratchet-sdk-python/actions/workflows/server-compatibility.yml/badge.svg)](https://github.com/ratchet-relay/ratchet-sdk-python/actions/workflows/server-compatibility.yml)

The Python client for [Ratchet Relay](https://ratchetrelay.com). It wraps `librr_client`, the C
client library of the [Ratchet Relay server](https://github.com/ratchet-relay/ratchet-server),
through `ctypes`, and speaks the Ratchet wire protocol over TLS 1.3 with a client certificate.

- Python 3.10 or later. Linux and macOS; not Windows.
- Pure Python, with no dependencies of its own: it needs `librr_client` installed on the machine.
- Fully typed (`py.typed`).
- A blocking API, safe to share between threads.

Built so far: connecting, publishing single messages, subscriptions, managing topics and ACLs, and
reading the cluster. Changing the cluster, extension calls and asyncio come next, and transactions once `librr_client` has
them. Message headers come once the server refuses repeated header names. The API may still change before 1.0, and so may `librr_client`: use a library built from the same server
version as the servers.

## What you need

A running Ratchet Relay server, and `librr_client` 0.1 from the same server on the machine that runs
Python. `librr_client` needs OpenSSL 3.5 or later.

The client always uses TLS 1.3 with a client certificate, so it needs:

- the address of one or more nodes (`host:port`). Any node can answer, because redirects find the
  right one;
- a client certificate and its key, as PEM files;
- the CA certificate that signed the servers' certificates, as a PEM file;
- the SPIFFE identity the servers must present, for example `spiffe://example.org/node/*`.

The server's `rr_certgen` tool makes the certificates.

The server denies by default. The certificate's identity is its SPIFFE ID, and ACL rules give that
identity rights on topics: publish to send, consume to subscribe, admin to create, update and delete
topics, monitor to read health and the node list.

## Install

There is no release on PyPI yet. Install from the repository:

```sh
pip install 'ratchetrelay @ git+https://github.com/ratchet-relay/ratchet-sdk-python'
```

`librr_client` will come in a dev package that installs it, its header and its pkg-config file to
the system's default locations. Until then, build it from the server:

```sh
git clone https://github.com/ratchet-relay/ratchet-server
cmake -S ratchet-server -B ratchet-server/build -DCMAKE_BUILD_TYPE=Release
cmake --build ratchet-server/build --target rr_client
```

Then install it with `cmake --install`, which also installs its pkg-config file `librr_client.pc`.
When it goes to a prefix the system does not search, such as `/opt/homebrew` on macOS, the SDK finds
it through `pkg-config`; add `<prefix>/lib/pkgconfig` to `PKG_CONFIG_PATH` if `pkg-config` does
not look there. Or skip the install and name the built file in `RATCHET_LIBRR_CLIENT`:

```sh
export RATCHET_LIBRR_CLIENT=$PWD/ratchet-server/build/src/client/librr_client.so   # .dylib on macOS
```

### Finding librr_client

The SDK loads `librr_client` on the first `Client`, from the first of these that works:

1. the file named by the environment variable `RATCHET_LIBRR_CLIENT` (then only that file);
2. the system library search;
3. the `libdir` that `pkg-config` gives for `librr_client`;
4. the dynamic loader's default search.

It refuses a library of another version, because the structs it shares with the library can
change between versions. `ratchetrelay.library_version()` loads the library and says which version
it found.

## Example

```python
from ratchetrelay import Client, MessageId, OutgoingMessage, PublishResult, TlsConfig

tls = TlsConfig("/etc/ratchet/client.pem", "/etc/ratchet/client.key", "/etc/ratchet/ca.pem")

with Client(
    ["rr1.example.org:7443", "rr2.example.org:7443"], tls, "spiffe://example.org/node/*"
) as client:
    # The id is the idempotency key: the same message sent twice is stored once.
    message = OutgoingMessage(MessageId.from_parts("order-1001"), b'{"total": 42}')

    if client.send("orders", message) is PublishResult.DUPLICATE:
        pass  # The topic already held this message.
```

`send()` waits until the server has committed the message.

`MessageId.from_parts()` gives the same id for the same parts in every Ratchet SDK, so a process
that starts again, in any language, sends the same id for the same event. `MessageId.random()`
makes a new one.

## Topics

`client.admin.topics` creates, reads, changes and deletes topics, on the client's connection. Each
call needs admin on the topic.

```python
from datetime import timedelta

from ratchetrelay import Retention, TopicChange, TopicOptions

topics = client.admin.topics
info = topics.create("orders", TopicOptions(partitions=1, retention=timedelta(days=7)))
topics.get("orders")  # a TopicInfo, or None
topics.list("ord*")  # every topic whose name starts with "ord"

# A change names the settings version it was based on. A change that takes something away (here a
# finite retention after for ever would) needs confirm_reduction=True.
change = TopicChange(info, retention=Retention.forever())
print(topics.preview_update(change).changed)
topics.update(change)

print(topics.preview_delete("orders").messages)
topics.delete("orders")
```

A setting left out of `TopicOptions` takes the server's default. `create()` reads the new topic
back, one more request; if another client deleted it in between, it raises
`CreatedButNotReadError`, and the topic was created all the same. `update()` with a settings
version that is no longer current raises `StaleVersionError`: read the topic again with `get()`.
`list(node=...)` asks one node, on a connection of its own.

`change_extensions(ExtensionChange(info, enable=[...], disable=[...]))` enables and disables
extensions on a topic, based on the topic's extension version, and `preview_extensions()` checks
such a change without making it. `sample("orders")` reads one committed message of a topic, to
preview it, without a cursor or an ack; it needs consume on the topic, and `budget_bytes` leaves out
a value larger than that.

## ACLs

`client.admin.acls` reads and changes the rules that say which principal may publish, consume,
administer or monitor which topics. A principal and a topic are each a value, or a prefix that ends
in `*`. A change is based on the version of the table it was read from, and applies all its rows or
none:

```python
from ratchetrelay import AclAction

acls = client.admin.acls
table = acls.list()  # the rules the client may see, and the table version
acls.change(
    table.change()
    .grant("spiffe://example.org/app/billing", "orders-*", AclAction.PUBLISH | AclAction.CONSUME)
    .revoke("spiffe://example.org/app/audit", "orders", AclAction.ADMIN)
    .remove_principal("spiffe://example.org/app/old")
)
```

A change holds at most 64 rows. When the table changed since it was read, `change()` raises
`StaleVersionError`: list again and build the change again. Each node applies a change a moment
apart, so right after a grant a request can still be denied.

## Subscriptions

`client.subscribe(topic, name)` opens a subscription on a connection of its own. The server keeps,
for each subscription name, how far its messages were acknowledged, so a subscription that opens
again under the same name goes on from there. It needs consume on the topic.

```python
from ratchetrelay import Seek, Start

with client.subscribe("orders", "billing", start=Start.EARLIEST) as sub:
    for batch in sub:  # waits for each batch, until the subscription is closed
        for message in batch:
            print(message.sequence, message.message_id, message.value)

        batch.ack()  # this batch and every earlier message

    # Or one batch at a time: None when nothing came within the timeout.
    batch = sub.poll(5.0)
```

`start` says where a name with no stored place begins: `RESUME` (the default) at the first message
kept, `EARLIEST` the same but skipping what retention deleted, `LATEST` after the last message. A
name with a stored place always opens there. A second subscription of the same name stands by and
gets messages once the first is gone.

An acknowledgment is sent, not confirmed: messages can come again after a failure, and
`message.redelivered` says when the serving node sent one before. Process them so that a second
time does no harm, for example by keeping the message ids already handled.

`sub.seek(position)` moves the subscription, and stores the new place for the name. It returns the
sequence it now stands after:

```python
from datetime import datetime, timezone

sub.seek(Seek.earliest())
sub.seek(Seek.latest())
sub.seek(Seek.sequence(1001))  # the next batch starts with message 1001
sub.seek(Seek.time(datetime(2026, 12, 1, tzinfo=timezone.utc)))
```

A batch from before a seek is no longer acknowledged: its `ack()` sends nothing.

When a subscription's connection is lost, `librr_client` reconnects during the next `poll()`, at
the node that served last, then the client's other nodes, and the messages that were not
acknowledged come again. `poll()` waits and tries again within its timeout, then raises the last
error (retryable) and the subscription stays usable; `take()` and the `for` loop keep trying. A
seek tries again within the client's `timeout`. When the server ends the subscription for good (the
topic was deleted, or the right to consume was taken away), every call raises
`SubscriptionEndedError`, whose `code` says why.

The server closes a connection it has heard nothing from for three times its `client_keepalive_ms`
(30 s by default). `poll()` answers for the subscription; if handling a batch takes longer than
that, call `sub.ping()` now and then, or the connection is cut and the batch comes again.
`keepalive=` on `subscribe()` sets how often the client checks the server in turn (30 s by
default).

## The cluster

`client.cluster` reads the members, data groups, settings and health of the cluster, as the client's
node knows them. Each call needs monitor or admin on `*`.

```python
from ratchetrelay import HealthState

cluster = client.cluster

for node in cluster.nodes.list():
    print(node.id, node.address, node.voting, node.health.state, node.health.reasons)

if cluster.health().worst_state is not HealthState.OK:
    ...  # a member is degraded, unhealthy or has not reported

print(cluster.nodes.health("rr2.example.org:7443"))  # asks that node, on a connection of its own

for group in cluster.groups.list():  # the cluster group, the default group, then the others
    print(group.name, group.leader, len(group.voters), group.topic_count)

print(cluster.settings.get())
```

`nodes.health(node)` raises when the node cannot be reached, or answers `BUSY` because it is stuck:
treat both as unhealthy. `HealthReason` names the reasons this SDK knows, and
`unknown_reason_bits` keeps those of a newer server. `groups.list(node=...)` asks one node, as
`topics.list` does.

## Errors and retries

| Exception | When |
|---|---|
| `ValueError`, `TypeError` | An argument is not valid. Raised before anything is sent. |
| `RuntimeError` | The client is closed. |
| `ratchetrelay.LibraryError` | `librr_client` was not found, or is a version the SDK cannot use. |
| `ratchetrelay.ConnectionFailedError` | No connection, or no reply: the outcome is unknown. |
| `ratchetrelay.RequestTimeoutError` | No reply within the timeout (a `ConnectionFailedError`). |
| `ratchetrelay.TlsError` | TLS failed, or the server's identity did not match. A client certificate the server refuses shows as `ConnectionFailedError` for now (ratchet-server issue 265). |
| `ratchetrelay.ServerError` | The server refused. `code` says why. |
| `ratchetrelay.StaleVersionError` | The topic or the ACL table changed since it was read. |
| `ratchetrelay.CreatedButNotReadError` | A topic was created, but was deleted before `create()` could read it back. |
| `ratchetrelay.RejectedError` | An extension of the topic refused the message. |
| `ratchetrelay.SubscriptionEndedError` | The server ended a subscription for good, or it was closed. A refused `subscribe()` is a `ServerError`. |
| `ratchetrelay.ProtocolError` | The server sent something the client did not expect. |

Every error the SDK raises for a request is a `ratchetrelay.RatchetError`. `retryable` says whether
the same request may succeed later.

The client tries a request again by itself while the server answers that it did not take it (`BUSY`,
`NO_LEADER` or `STOPPING`): the first wait is 100 ms, each next one twice as long up to 1 s, and
every try and wait fits in the client's `timeout`. After `NO_LEADER` or `STOPPING` it moves to
another node, so give it more than one. A timeout or a lost connection is never retried, because the
outcome is unknown: send the same message again, with the same id, to find out. Turn the retries
off with `Client(..., retry=False)`: that covers requests and `subscribe()`. Once open, a
subscription's `poll()`, `take()` and `seek()` still wait through a lost connection or a busy server
within their timeouts, because `librr_client` reconnects a subscription only on its next call.

## Threads

A client holds one connection, and requests from several threads take turns on it. For requests in
parallel, open more clients. `ctypes` releases the GIL while `librr_client` waits for the server.
A subscription has its own connection; use it from one thread at a time.

Close a client with `close()` or a `with` block. A client that is dropped without that closes its
connection when it is garbage collected.

## Development

```sh
python3 -m venv .venv
.venv/bin/pip install -e . --group dev
.venv/bin/ruff check && .venv/bin/ruff format --check && .venv/bin/mypy
.venv/bin/pytest
```

The unit tests need nothing more. The others need parts of a server at the commit in
`.github/ratchet-server.ref`:

- The layout tests (`tests/layout`) need only the header `rr_client.h` and a C compiler (`CC`, or
  `cc`). They take the header from `RATCHET_INCLUDE_DIR`, from the source of
  `RATCHET_SERVER_BUILD`, or from `pkg-config`, so an installed `librr_client` is enough:

  ```sh
  PKG_CONFIG_PATH=/path/to/prefix/lib/pkgconfig .venv/bin/pytest tests/layout
  ```

- The integration tests (`tests/integration`) start local servers on free ports of `127.0.0.1`,
  each in a temporary folder with its own CAs and certificates, so they need a build folder with
  the targets `rr_client`, `rrd`, `rr_topic` and `rr_acl` built, the extension module
  `src/extension/rr_protobuf/rr_protobuf.so` (in Ninja, build it by that path: the name
  `rr_protobuf` is the CLI tool), and `openssl` on the `PATH`. They load `librr_client` from that
  build, so the library and the server always match, unless `RATCHET_LIBRR_CLIENT` names another
  file:

  ```sh
  RATCHET_SERVER_BUILD=/path/to/ratchet-server/build .venv/bin/pytest
  ```

  That one setting runs every test, the layout tests included.

Without what they need, those tests are skipped. With `RATCHET_TESTS_STRICT=1`, as in CI, they
fail instead.

See [CONTRIBUTING.md](CONTRIBUTING.md) before you open a pull request.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
