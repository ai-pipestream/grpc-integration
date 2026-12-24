# Architecture

Standalone Java processes expose upstream systems (Confluence Cloud,
Microsoft Graph) as typed gRPC. Each connector lives in its own
repository and serves `ai.pipestream.integration.v1.ConnectorService`.
This repository is what they share: the platform contract
(`ai.pipestream.integration.v1`), the core process that serves its
catalog, ledger and entity facade, the platform's own sinks, the OKF /
WARC writer and one combined MCP endpoint.

```
                    ┌─────────────┐
   MCP clients ────►│  grpc-mcp   │  :8090  /mcp  (Netty + VT)
                    └──────┬──────┘   core tools + McpToolProvider jars
      gRPC, TLS + token    │
     ┌─────────────────────┼─────────────────────┐
     ▼                     ▼                     ▼
┌─────────────┐     ┌─────────────┐     ┌──────────────────┐
│ confluence  │◄────│    core     │────►│    microsoft     │
│   :9095     │     │ (this repo) │     │      :9096       │
└──────┬──────┘     │    :9098    │     └────────┬─────────┘
       │ REST v2    └──────┬──────┘              │ Graph REST
       ▼                   │ SinkService.Deliver ▼
  Atlassian Cloud          ▼               Microsoft Graph
                    ┌─────────────┐
                    │    sinks    │  :9099  filesystem, s3, kafka, okf
                    └─────────────┘  (one sink per process)
```

The core (`grpc-integration-host`) calls each connector's
`ConnectorService` with the connection it resolves from the catalog,
records every change on the ledger, runs the hooks registered around
the action, and delivers the recorded rows to the sinks bound in the
catalog. Connectors, MCP and a future UI call these gRPC services; they
do not open the stores.

## Seams

| Seam | Provided by |
|---|---|
| `ConnectorService` (gRPC) | each connector process |
| `HookService` (gRPC) | each hook process |
| `SinkService` (gRPC) | `grpc-integration-sinks`, or any other sink process |
| OKF rule files (`<connector>.okf.txtpb` + `.okf.binpb`) | `grpc-<source>-output`, loaded from the OKF sink's `SINK_PLUGIN_DIR` |
| `McpToolProvider` (ServiceLoader) | `grpc-<source>-mcp` |

Connector repos depend on these modules as
`ai.pipestream.integration:*:0.1.0-SNAPSHOT`, resolved from the Forgejo
registry or, when a sibling `grpc-integration` checkout exists, from a
Gradle composite build.

## Processes

| Process | Port | Threading | Streaming |
|---|---|---|---|
| `grpc-integration-host` | 9098 | Netty + virtual-thread executor | `CatalogService`, `EntityService`, `LedgerService` |
| `grpc-integration-sinks` | 9099 | Netty + virtual-thread executor | `SinkService` (one sink per process, `SINK_ID`) |
| `grpc-mcp` | 8090 | Netty HTTP + virtual-thread handlers | Streamable HTTP over TLS; tools consume gRPC streams and return a bounded JSON summary |

There is no JDK built-in MCP API. `grpc-mcp` uses MCP Java SDK 2.2.0
(spec 2025-11-25) on the same shaded Netty as the gRPC processes.

## Wire

Proto packages are `ai.pipestream.<domain>.v1`. Buf lint is STANDARD plus
COMMENTS (every service, rpc, message, field, oneof, enum, and enum value
commented). Codegen is `protoc` via the Gradle protobuf plugin, not
`buf generate`.

Every server and channel is built by `GrpcTransport`
(`grpc-server-support`), with the process's `GRPC_MAX_MESSAGE_BYTES` as the
largest message it accepts. A channel sends that limit with every call, and a
connector reports an entity over it as an entity error (`EntitySizeGuard`).

`GrpcTransport` also gives them the process's TLS certificate and trust, the
token check of its servers and the token its channels send. The check is an
interceptor of the server, so it runs before every handler and covers
reflection; health is the only service called without a token. A server that
would not authenticate its callers is not built under TLS. The MCP endpoint
uses the same certificate and checks its own bearer tokens on each request
before the body is read.

`LedgerWriteService` is served by an in-process gRPC server that the catalog
and the entity facade of the same process call.

## Ledger and catalog

The ledger keeps one row per asset, keyed by connector, connection, kind
and native id, with its revision, access and deliveries. A pass that
lists a scope in full reconciles it, so rows not seen become `DELETED`;
reconcile is scoped to the connection and to the scope listed, and can
be asked for later by the run's id. The checkpoint holds one entry
per scope, each stored on its own and read in pages (`GetCheckpoint`), all of
them or those of some scopes and of what is recorded under them. A run that
names scopes is sent the entries of those. A scope marker ends its scope there and then: once every change
before it is recorded, the scope is reconciled
if the pass reconciles the marker, and then the cursor the marker carries is
stored. Cursors of the other scopes are stored at the end of the pass. A
pass that fails or is cancelled therefore keeps the scopes it finished. While
a scope is swept the connector may send where the sweep stands
(`ScopeProgress`); the core keeps it in the scope's entry with the position the
sweep began at, sends it to the next stream, which goes on with the sweep, and
reconciles the marker of the whole sweep from that position. An
entry holds its scope's cursor and the time the scope's last full sweep
counts from (`ScopeCursor.full_sweep_at`); a scope whose markers carry no
cursor has an entry with an empty cursor and that time, and an empty cursor
at the end of a pass removes its scope's entry. On a watch run with
`full_pass_interval` a scope is swept in full again once that time is the
interval ago or longer: the stream gives the pass nothing for it and sets
`ScopeCompleted.full_sweep_at` on its marker, and the core reconciles the
markers that carry it and stores their time. The time is the same on every
marker of a pass, the earliest of the scopes that were not due or the time
the pass started, so the scopes of one full sweep fall due together. A run
that reconciles no marker stores no time. The
rows a sink binding has still to receive are read by row version
(`ListUndelivered`), a bounded number per call, from the position up to
which the ledger last found none due for the binding. The core delivers
each binding on a worker of its own and cancels a delivery its sink does
not answer within the binding's `delivery_timeout`; the `Fetch` of an entity
whose envelope is lost has the same deadline. A failure that says nothing
about the row (such a deadline, `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, a refused
call token) pauses the binding, which is tried again after a growing wait. The
worker keeps in memory how its binding stands: the time of the last row the
sink acknowledged and, while paused, when the tries began to fail, how many
have, the last failure and the time of the next try.
`EntityService.ListSinkBindingStates` answers it; a restart clears it.

POST hooks are read from the ledger in the same way (`ListHookDue`): each
has a worker of its own, which takes the rows changed after the hook's
`start_position` that it has not finished at their revision, calls the hook,
records its outputs and then the outcome on the row (`RecordHookRun`). No
pass, cursor or acknowledgement waits for a hook, and a failed hook is an
entry of `Asset.hook_runs`, never a failed run. The work due is on the
ledger, so a restart loses none of it; a hook the core stopped after its
outputs were recorded is called again and emits the same revisions, which
the ledger answers as replays.

One call at a time has the ledger. A call with many rows to read or to
change (`ListAssets`, `Watch`, `DeleteAsset`, `Reconcile`,
`ReconcileScope`) works in batches of at most `INTEGRATION_LEDGER_BATCH_SIZE`
rows, each stored together or not at all, and the calls that wait are served
between two batches in the order they came. `ListUndelivered` and
`RefreshAccess` answer at most a batch per page. An index leads to the rows
of a connection, a kind, a scope, an access control or a source, to the rows
no run has seen since a pass began and to those whose access is stale. A
list that filters by parent, status, phase or producer reads the rows its
other filters leave, a batch at a time.

- A list is no snapshot: it returns each row as it is when it gets there.
- A reconcile checks a row again at the moment it marks it, so one seen or
  recorded since the pass began survives. Repeated after a failure, it marks
  the rest.
- The rows a delete cascades to are kept as work still to do, stored with
  the delete. A write of such a row marks it deleted first, so the outcome is
  that of a cascade done at once. When the call fails or the process stops,
  the next delete or reconcile of the connection, or the next start, finishes
  the cascade.

The catalog holds connectors, hooks, sinks, sink bindings and connections.
Secrets of connections and bindings are sealed and write-only: the
catalog never returns them.

## Content

The core stores no referenced content bytes. When it records an entity whose
`Content` has a `reference`, it replaces the connector's value (often a
short-lived download locator) with a claim check (`ClaimChecks`): a version
prefix and the base64url form of the `EntityRevision`. So the row, the kept
envelope, the run log, the hooks and the sinks all hold the claim check, and
the locator is in none of them. `ReadContent` reads a claim check as the
revision it names, through the connector's `Fetch` and the saved connection;
it grants nothing a read by revision does not. The reference is no part of
the fingerprint, so a source whose locator differs on every read keeps its
revision.

An entity the core passes on without recording it (`DiscoverEntities`,
`FetchEntity`) carries no reference. A hook emits the content of its output
inline or copies the claim check of its subject, which is all the core can
read for it; a hook that sends any other reference fails.

Inline content bytes go no further than the payload store, which keeps
them with the envelope of the row's current revision. The row, the run log,
the hook subject and the deliveries carry the claim check of the entity's
own revision instead, and `ReadContent` serves the bytes from the payload
store. No size decides this: content is never inline in what the core hands
on.

## OKF sink

The OKF sink keeps what it has accepted in its own SQLite database
(`OkfState`): the latest entry of each entity, the bytes of its resource in
1 MiB chunks, each binding's settings and sealed secrets, the version each
bundle was last written at, and which archives it may have in the store and
when they were written. A delivery is acknowledged when its
transaction has committed. Path rules are checked before it and collisions
in it, so a kept entry can always be written.

A bundle's version grows with every change, and the entry that changed
carries it. Bringing a bundle up to date reads one snapshot of the database:
entries newer than the version of the tree are written, the indexes are
written from the title, path and description columns, removed paths are
deleted, and the archives the binding names (zip, WARC) are streamed from all
entries, those it does not name deleted. The version is recorded after each
step, so a write that stops anywhere is taken up again from the database, at
start as well. A single object cannot be changed in place, so the archives
are written whole; the binding's `archive_interval` keeps that from happening
with every write of the tree. `BundleSchedule` decides when: after the quiet
time of a bundle's changes, at the end of the interval when only its archives
are behind, and with a wait per failing bundle that doubles up to a ceiling.
