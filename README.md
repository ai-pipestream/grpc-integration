# grpc-integration

The shared, source-neutral core of the ai.pipestream gRPC connectors. It
holds everything a connector needs that is not about one upstream API:
the platform contract (`ai.pipestream.integration.v1`) and the core
process that serves its ledger, catalog and entity facade, the platform's
own sinks, the output stores (filesystem, S3), the Open Knowledge Format /
WARC writer and the combined MCP server.

Connectors live in their own repositories and consume these modules as
Maven dependencies:

| Repository | Connector |
|---|---|
| [grpc-confluence](https://github.com/ai-pipestream/grpc-confluence) | Confluence Cloud REST v2 as gRPC |
| [grpc-microsoft](https://github.com/ai-pipestream/grpc-microsoft) | Microsoft Graph sites, drives, and files as gRPC, plus the Copilot (GCA) connector |

Nothing here imports a source API or a source proto. A connector is a
`ConnectorService` the core calls over gRPC; it adds MCP tools through a
`ServiceLoader` seam (see [Extension points](#extension-points)) and OKF
mappings as rule files (see [OKF rule files](#okf-rule-files)).

See [docs/architecture.md](docs/architecture.md) for process topology and
[CONTRIBUTING.md](CONTRIBUTING.md) for the lint bar.

## Modules

Group `ai.pipestream.integration`, version `0.1.0-SNAPSHOT`.

| Module | Port | What it is |
|---|---|---|
| `grpc-integration-api` | | Connector platform proto contract (`ai.pipestream.integration.v1`): entity envelope, connector, hook, sink, ledger, catalog and the per-entity facade. The ledger part is served by `grpc-integration-ledger` and the catalog part by `grpc-integration-catalog`; the rest is contract only. |
| `grpc-integration-ledger` | | The contract's two ledger services (`LedgerService`, `LedgerWriteService`) as a library that `grpc-integration-host` serves. The ledger is kept in memory or in SQLite (`Ledger.open("jdbc:sqlite:<file>")`); in SQLite it survives a restart. `ListUndelivered` reads a connection's rows by row version from the position up to which the ledger last found none due for the binding, a bounded number per call. Calls that list, reconcile, delete or refresh the access of many rows do so in batches (`Ledger.DEFAULT_BATCH_SIZE`, or the size given to the ledger) and let waiting calls in between two of them. |
| `grpc-integration-catalog` | | The contract's `CatalogService` as a library that `grpc-integration-host` serves: connector, hook and sink registrations read from `Describe`, sink bindings, transforms, connections and the retained schema fingerprints, kept in memory or in SQLite (`Catalog.builder().jdbc("jdbc:sqlite:<file>")`). Secrets are stored sealed (`AesGcmSeal`, AES-256-GCM under a key the host supplies). `PutTransform` compiles a definition with the `TransformCompiler` the catalog is built with before it stores it; the host supplies `CelTransformCompiler` of `grpc-integration-entity`. |
| `grpc-integration-entity` | | The contract's `EntityService` as a library: it resolves a saved connection from the catalog (secrets included, for the connector alone), runs the PRE hooks registered around the action and calls the connector. Serves `ListActions`, `ProbeConnection`, `DiscoverEntities`, `FetchEntity`, `ReadContent`, `WriteEntity`, `InvokeEntityAction`, runs (`StartExtract`, `StartWatch`, `GetRun`, `ListRuns`, `WatchRun`, `CancelRun`), `ReconcileEntities`, `ReconcileEntityScope`, `GetLineage`, `MapEntity`, `ProjectEntity` and `ListSinkBindingStates`. A pass begins on the ledger, records every change, marks the rows of entity errors seen, reconciles the scopes listed in full when asked or reswept (and, on a watch run with `full_pass_interval`, those whose markers carry `ScopeCompleted.full_sweep_at`, which `WatchStream` sets on the marker of every scope whose full sweep was due in the pass), and merges its cursors into the checkpoint. A scope is reconciled at its marker and the cursor the marker carries (`ScopeCompleted.cursor`) is merged there, so a pass that fails or is cancelled later keeps the scopes it finished; the cursors of the `PassCompleted` follow at the end of the pass. The progress of a sweep (`ScopeProgress`) is stored in its scope's entry (`PutSweepProgress`: `ScopeCursor.sweep_cursor`, and `sweep_begin_position`, where the pass the sweep began in began) until the scope's marker: the next stream, of the same run or of one with `resume`, is sent it and goes on with the sweep, and the marker of the whole sweep is reconciled and merged from where the sweep began, so no row an earlier stream saw is deleted. A checkpoint entry holds its scope's cursor and the time the scope's last full sweep counts from (`ScopeCursor.full_sweep_at`); a scope whose markers carry no cursor has an entry with an empty cursor and that time. The time is one per full sweep: a pass dates the markers of the scopes it sweeps in full with the earliest time of the scopes that are not due, or with the time it started when there is none, so a sweep that goes on after a stream broke keeps its time and its scopes fall due together. The core stores the time only at a marker it reconciled. With `full_pass_interval` a watch stream gives a pass nothing for a scope once that time is the interval ago or longer, or unset; a scope that is not due is read from its cursor, and its marker is not reconciled. An empty cursor in `PassCompleted.cursors` removes its scope's entry, so the scope starts over. An Extract is not sent the entries that only date a full sweep. `PassCompleted.full` is passed on in `PassRecorded` and decides nothing. Where each pass began and its scope markers are kept with the run, so `ReconcileEntities` and `ReconcileEntityScope` can reconcile what a run (or one pass of a watch run) listed in full later, after the PRE hooks on RECONCILE. `GetLineage` walks the `derived_from` edges of recorded revisions up- or downstream, at most 100 hops deep. A watch run keeps the connector's `WatchChanges` open, acks every frame once recorded, records each pass under its own id (`<run>-pass-<n>`) and opens the stream again from the stored cursors after UNAVAILABLE or RESOURCE_EXHAUSTED and when a scope it covers is deleted; a frame larger than the core accepts fails the run. Runs and their logs are kept in memory or in SQLite (`INTEGRATION_RUN_JDBC_URL`); a run left RUNNING by a stopped process starts again when the next one starts, from the stored cursor of each scope it had finished and the progress it had stored of the others. It records what a connector emits on the ledger: it checks each entity against its kind, sets the fingerprint (and the revision when the source has none), stores write receipts and marks the echo of a write as `self_write`. The current envelope of every row it writes, payload included, is kept in the payload store (`INTEGRATION_PAYLOAD_JDBC_URL`, memory or SQLite), and a new revision or a delete of an access control refreshes the access of the rows it guards (`RefreshAccess`). POST hooks registered on EXTRACT are work read from the ledger, off the pass: no run, cursor, action or `WatchAck` waits for them. Once started, the process gives each POST hook a worker of its own, with one call in flight, which reads the rows due for it (`LedgerService.ListHookDue`) oldest change first: the live rows of the kinds it names that a connector's run or custom action changed after the hook's `start_position` and that it has not finished at their revision and its version (per content revision when content_keyed; not self_write or access_only changes). A hook is due only for what changes after it is registered, or registered at a new version, unless its registration says `backfill`. Its outputs are recorded under the hook's id (`EntityRef.connector_id`) and the source's connection, with lineage, under a guard on the source, the hook's earlier outputs from that entity which the run did not emit again are deleted (found through `ListAssets` `derived_from` and `producer_id`), and the outcome (COMPLETED, FAILED or TIMED_OUT, with the time, the message and the number of tries) is kept in `Asset.hook_runs` and told to the readers of `WatchRun`. UNAVAILABLE, RESOURCE_EXHAUSTED and a refused call token pause the hook's worker with backoff; a call that does not answer within the hook's timeout is tried again up to `max_attempts` times (3 when unset) and then recorded TIMED_OUT; any other status and an output the core refuses are recorded FAILED at once. A row stays out of the hook's work after any of these until its revision or the hook's version changes. An output of a hook, a mapping or a projection whose row is live and derived from another source entity is refused (`LINEAGE_CONFLICT`), so a derived row has one source entity and `GetLineage` reaches it from there. A failed PRE hook refuses the action unless its failure policy is CONTINUE; a POST hook has no failure policy and never fails a run. An action called with a hook's chain token (`x-integration-hook-chain`) is refused with `HOOK_REENTRANT`. `ReadContent` streams the content bytes of a recorded revision as a header and chunks, with `offset` and `length`: bytes recorded inline (a hook's output) come from the payload store, which holds them for the row's current revision, any other content from the connector's `Fetch`, one frame at a time at the reader's pace. A revision that is no longer the row's current one is read for a kind with `supports_revision_fetch`, and otherwise as the current one when both were recorded with the same content (`content_revision_id` or SHA-256), so the claim check a `content_keyed` hook's output copied stays readable until the content changes; when the connector's envelope is neither the revision asked for nor the same content (`content_revision_id` or SHA-256), the read answers `CONTENT_UNAVAILABLE`, and bytes that do not match the count or digest the connector declared answer DATA_LOSS. A read by claim check (`reference`) is the read of the revision the claim check names. The core puts one in `Content.reference` of every entity it records with content by reference, in place of the locator the connector sent, which is neither stored nor passed on; it stores no fetched bytes, and a reference that is no claim check answers INVALID_ARGUMENT. Content bytes an entity carries inline stay in the payload store: the ledger row, the run frames, the hook subject and every delivery carry the claim check of the entity's revision and the byte count in their place, whatever their size. Entities passed on without being recorded (`DiscoverEntities`, `FetchEntity`) carry no reference, and a hook's output may only copy the one of its subject. `ReadContent` runs no hook, and a hook may call it. `MapEntity` and `ProjectEntity` apply a transform of the catalog to one recorded revision, after the PRE hooks on MAP or PROJECT: a mapping is compiled with protomolt's CEL mapper (`fan_out`, `id`, filters and selectors are CEL over `source`, `target`, `envelope` and `item`; text rules are the mapper's grammar) and gives one output per `fan_out` element, a projection runs protomolt's `MessageProjection` over the projection options of the output type and gives one output under the source's native id. The types come from the definition's own descriptor set and the registered ones, never from generated classes. The input envelope comes from the payload store, or from the connector's `Fetch` when the store does not hold the revision in full (`CONTENT_UNAVAILABLE` for a past revision of a kind without `supports_revision_fetch`, and for a derived input). Each output is a derived entity under the transform's id and the input's connection, with its lineage (`derived_from` the input revision, `producer_version` the transform's fingerprint), the access of the input and a revision computed from the lineage, so mapping a revision again is a replay. With `record` the outputs are recorded under a guard on the input row and the transform's earlier outputs of that entity which it did not emit again are deleted; without it nothing is stored, and an inline definition or envelope is accepted. Every output is built before any is recorded: an input the transform fails on answers FAILED_PRECONDITION and records nothing. A definition that does not compile is INVALID_ARGUMENT, at `PutTransform` and inline. Once started, it delivers the recorded rows to the sinks bound in the catalog (`SinkService.Deliver`), each binding on a worker of its own with up to `INTEGRATION_DELIVERIES_IN_FLIGHT` deliveries in flight on one stream, never two of one row, beginning each round with one and adding one with each answer: the rows due for the binding (`LedgerService.ListUndelivered`) oldest row version first, a derived row only once its sources are no longer due, with the binding's settings and secrets, the last acknowledged accession as `base`, the sources' accessions and, for a binding with `resolve_access`, the guarding access-control entities. An access refresh (a control changed, the entity did not) goes without payload to a sink that declares `refreshes_access`. Each outcome is recorded (`RecordDelivery`); UNAVAILABLE and RESOURCE_EXHAUSTED pause the binding with backoff, and so do a sink or connector that does not accept the core's call token and an answer that does not come within the binding's `delivery_timeout` (10 minutes when unset), whose stream is cancelled; any other status, and a delivery larger than the sink accepts, fails the delivery for good. `ListSinkBindingStates` lists the bindings, all or the ones named, as delivering or paused: for a paused one since when its tries have failed, how many in a row, the code and message of the last failure and when it is tried next, and for each when its sink last acknowledged a row. This state is kept in memory and starts empty when the process does. A row whose envelope is not in the payload store is fetched again through the connector and recorded (NOT_FOUND as a delete); a connector that does not answer within the binding's `delivery_timeout` pauses the binding as a sink does. The stale access of a connection a `resolve_access` binding delivers is refreshed when a run starts and when the process starts. |
| `grpc-integration-host` | 9098 | The core process: `CatalogService`, `EntityService` and `LedgerService` on one port, with health and reflection. `LedgerWriteService` is served inside the process and on no port. |
| `grpc-integration-sinks` | 9099 | The platform's own sinks, one per process (`SINK_ID` = `filesystem`, `s3`, `kafka` or `okf`; `SINK_GRPC_PORT`; the [transport settings](#transport-security)), registered with `CatalogService.RegisterSink`. Each delivery is written as an `ai.pipestream.integration.sinks.v1.SinkRecord` (the change, and the guarding access controls for a `resolve_access` binding). The filesystem and S3 sinks keep the latest record of each entity at `{prefix}/{connector}/{connection}/{kind}/{native_id}.pb` (a delete replaces it with the delete) through the output SPI; the Kafka sink sends one record per delivery keyed by the asset id, through an idempotent producer with `acks=all`. Settings and secrets are typed per binding (`FilesystemSinkSettings`, `S3SinkSettings` and `S3SinkSecrets`, `KafkaSinkSettings` and `KafkaSinkSecrets`). The OKF sink maps each delivered entity to an `ai.pipestream.okf.v1.OkfEntry` with its connector's CEL rules and keeps the latest entry of each entity in SQLite and brings one OKF v0.2 bundle per connection up to date in a directory or bucket (see [OKF and WARC](#okf-and-warc)). A store that is down, is not there or refuses the keys answers `UNAVAILABLE`, so the core pauses the binding and sends the delivery again; only a record the store itself refuses, such as one larger than the topic's `max.message.bytes`, fails for good. |
| `grpc-okf` | | Writer for Open Knowledge Format v0.2 bundles and a sibling WARC 1.1 archive, the `ai.pipestream.okf.v1` protos (`OkfEntry`, `OkfMapping`) and the CEL rules engine that maps entities to entries (`OkfRules`, `OkfRuleFiles`). Test fixtures write a bundle to memory and parse its WARC. |
| `grpc-output-spi` | | `OutputStore` (a directory, a bucket), the `OutputObject`s streamed to it and their keys (`ObjectKeys`). An object is there whole or not at all. |
| `grpc-output-filesystem` | | `OutputStore` under a local directory: each file is written under `.partial/`, synced and renamed into place. |
| `grpc-output-s3` | | `OutputStore` in an S3 bucket under a prefix. An object larger than one part (16 MiB unless configured) is a multipart upload that holds one part in memory and is aborted when it fails. |
| `grpc-mcp` | 8090 | The one combined Streamable HTTP MCP server, over HTTPS with bearer tokens. Core tools plus every `McpToolProvider` on the classpath. |
| `grpc-server-support` | | The gRPC pieces every process shares. `GrpcTransport` builds every server and channel (see [Transport security](#transport-security) and [Message size](#message-size)); the test fixtures have a `TestAuthority` that issues certificates for a test. A connector process installs the rest: `EntitySizeGuard` sends a change too large for the caller as an entity error, `FlowControlInterceptor` makes each server-streaming send wait until the client is ready, and fails it with `CANCELLED` once the call is cancelled. `WriteStream` runs the frames of one `ConnectorService.Write` call (uploads, dependencies, concurrency) over a connector's `WriteTarget`; `WriteDedupe` keeps idempotency keys in memory. `WatchStream` runs one `ConnectorService.WatchChanges` call (open, acks, sequences, when passes run, from which cursors, and which scopes a pass sweeps in full again) over a connector's `WatchSource` (its passes and the upstream events between them). |

## Extension points

One `java.util.ServiceLoader` registration under `META-INF/services/`,
implemented in the connector repos:

| Interface | Module | What a connector registers |
|---|---|---|
| `ai.pipestream.mcp.McpToolProvider` | `grpc-mcp` | Its MCP tools, built over a channel the server dials to the provider's target. |

Everything else goes over gRPC (`ConnectorService`, `HookService`,
`SinkService`) or, for OKF, as rule files.

## OKF rule files

A connector maps its entities to OKF with CEL rules, not code. Its rule
files go in the OKF sink's `SINK_PLUGIN_DIR`, two per connector:

- `<connector_id>.okf.txtpb`: an `ai.pipestream.okf.v1.OkfMapping` in
  protobuf text format. Each `OkfRule` sets the `OkfEntry` field its
  `target` names (a dot path) to the value of its CEL `selector`, when its
  optional CEL `filter` holds. `kinds` lists the rules per entity kind and
  its payload type; `fallback_kinds` share the `fallback` rules, which see
  no payload; `common` rules run after both. Kinds listed nowhere are not
  written.
- `<connector_id>.okf.binpb`: a `google.protobuf.FileDescriptorSet` of the
  payload types and their imports (`buf build --type <payload_type> -o
  <file>`). Imports the core already has, such as `integration.v1` and the
  well-known types, resolve to the core's own descriptors.

A derived entity is delivered under the id of the hook or transform that
emitted it (`EntityRef.connector_id`), so the kinds a hook or a transform
owns are mapped by rule files named by its id, and written to a bundle of
their own.

Rules see `entity` (the `integration.v1.Entity`), `payload` (the payload as
its declared type), `content` (an `OkfContent`: the `size_bytes` and
`sha256` of the entity's content, for a kind whose mapping sets
`reads_content`; unset otherwise), `actor` (the mapping's actor), `now`
(when the delivery was kept) and `entry` (the entry built so far), the
`cel.bind` macro, the CEL strings extension (`trim()`, `join()`,
`replace()`, ...), the CEL lists extension (`flatten()`, `distinct()`, ...),
and the functions `okf.segment(string)` (a safe path segment),
`okf.sha256Hex(bytes)`, `okf.titleCase(string)` (`list_item` becomes
`List Item`), `okf.enumName(message, field)`, `okf.iso(timestamp)` and
`okf.double(double)`. `ai.pipestream.okf.OkfRuleFiles` loads and compiles
the files, so a connector build can check its rules the same way the sink
does.

The bytes of the resource an entry describes are its `resource_body`, made
by a rule from the payload, or its content: a rule that sets
`resource_content` to `content` has the sink store the bytes it read, of
whatever size, without the rules seeing them.

## protomolt

`grpc-okf` runs CEL through protomolt's `protomolt-mapper-cel`
(`ai.pipestream:protomolt-mapper-cel`, version `protomolt` in
`gradle/libs.versions.toml`). Gradle looks for it in the local Maven
repository first, so `./gradlew publishToMavenLocal` in a protomolt
checkout is what a local build uses, and then in Maven Central's public
snapshot repository (`https://central.sonatype.com/repository/maven-snapshots/`),
so anyone can build this without credentials.

## Using it from a connector repo

Connector repos declare `ai.pipestream.integration:<module>:0.1.0-SNAPSHOT`
dependencies and resolve them from the ai.pipestream Forgejo registry
(`https://git.rokkon.com/api/packages/ai-pipestream/maven`, no credentials
needed to read). When a `grpc-integration` checkout sits next to the
connector checkout, the connector's `settings.gradle.kts` includes it as a
Gradle composite build and the dependencies come from source instead, so
no registry access is needed:

```
work/
  grpc-integration/
  grpc-confluence/      # includeBuild("../grpc-integration")
  grpc-microsoft/
```

`-PintegrationDir=/path/to/grpc-integration` points at a checkout
somewhere else.

## Publishing

This repository is licensed under Apache-2.0. The extraction from the
MIT-licensed grpc-confluence repository is recorded in `NOTICE`.

Every module applies `maven-publish`. Snapshots go to the Forgejo registry
when `FORGEJO_TOKEN` (and optionally `FORGEJO_ACTOR`) is set; without the
token there is no remote repository and nothing leaves the machine.
`.forgejo/workflows/publish-snapshot.yml` builds and publishes on every
push to `main`.

Forgejo is the publishing source of truth. Push the reviewed branch there
first, then update its GitHub counterpart. Before landing either connector,
publish the core and run `scripts/verify-registry.py`; a green composite
build alone does not prove that standalone consumers can resolve snapshots.
The publishing workflow requires the repository secret
`REGISTRY_PUBLISH_TOKEN` with package-write access.

`scripts/verify-published-consumers.sh ../grpc-confluence ../grpc-microsoft`
publishes to a temporary local Maven repository and builds both consumers
with composite substitution disabled. It never publishes to the remote
registry and removes its temporary repository on exit.

```
FORGEJO_TOKEN=... ./gradlew publishAllPublicationsToRegistryRepository
./gradlew publishToMavenLocal     # local testing
```

## OKF and WARC

The OKF sink writes one bundle per connection at
`{prefix}/{connector}/{connection}`: the OKF tree under `okf/` with
`bundle.zip` and `bundle.warc.gz` beside it, or only one of the two or none
when `OkfSinkSettings.archives` says so. WARC is a
per-URI archive (ISO 28500): one `resource` record per live `web_url` whose
bytes were captured, a `conversion` record for the OKF markdown, and an
HTML collection page whose links are those same URIs. An entry with no
resource (for example an attachment whose binary was not
downloaded) has its markdown and its link and no `resource` record: a
resource body is never made up for bytes that were not read. The zip is
**not** stored inside the WARC.

```
SINK_ID=okf
SINK_PLUGIN_DIR=/plugins                            # required: the connectors' OKF rule files
SINK_STATE_JDBC_URL=jdbc:sqlite:/data/okf.db        # required: a database file, for one process
SINK_SECRET_KEY=<32 random bytes, base64>           # required: seals the bindings' secrets in it
SINK_OKF_WRITERS=4                                  # bundles written at once; default 4
SINK_GRPC_PORT=9099                                 # default 9099
INTEGRATION_GRPC_TARGET=localhost:9098              # the core, for rules that read content
GRPC_TLS_CERT_FILE=tls/sinks.pem                    # required, with the key (see Transport security)
GRPC_TLS_KEY_FILE=tls/sinks.key
GRPC_TLS_TRUST_FILE=tls/ca.pem                      # signs the core's certificate
GRPC_AUTH_TOKENS=<the core's token>                 # required: who may deliver
GRPC_CALL_TOKEN=<the sinks' token>                  # sent to the core when content is read
./gradlew :grpc-integration-sinks:run
```

The process does not start when a required variable is missing, the database
is not a file, the key does not open what is in it, or a number is not a
whole number.

**What an ack means.** A delivery is acknowledged once its entry, the bytes
of its resource and the binding's settings and sealed secrets are on disk in
the database. A database that cannot take them answers `UNAVAILABLE`, and the
core sends the delivery again. What is kept and not yet written when the
process stops or crashes is written when it starts, without another delivery.

**What is refused.** `INVALID_ARGUMENT` is recorded by the core and not sent
again; nothing of the delivery is kept, and the entry kept before stays:

- An entity the rules cannot map, or whose entry breaks an OKF rule.
- A path no concept file can have: with a `..` or empty segment, without
  `.md`, or named `index.md` or `log.md`, which OKF reserves in every
  directory. A path is never changed to one that would do, because it is the
  concept's id; give such an entity another path in the rule file.
- A path another entity of the bundle has. An entity frees its path when it
  moves. A deleted entity stays as a deprecated concept until another entity
  takes its path.

A connector with no rule file answers `FAILED_PRECONDITION`. A kind whose
rules read content gets it through the core's
`EntityService.ReadContent`, by the claim check of the delivered entity; a
refused read fails the delivery with the core's status. When the core does not accept the sink's call token, the
delivery answers `UNAVAILABLE`, and the core sends it again.

**When and what is written.** A bundle is written once its connection's
deliveries have been quiet for `OkfSinkSettings.quiet` (30 s), or have kept
coming for `max_delay` (10 min). In the tree only the concept files that
changed are written, then the indexes, skills, collection page and log, and
`index.md` last; files that belong to no entity any more are removed after
that. The archives follow, each written whole and replaced at once.
Everything is written again when the binding's store changes, with the next
delivery of each connection; what is at the old place stays there.

A zip or a WARC cannot be changed in part, so each write of the archives is a
write of the whole connection. `OkfSinkSettings.archive_interval` sets the
shortest time between two of them (unset = none: they are written each time
the bundle is). The tree is not held up by it: archives that are behind their
tree are written when the interval ends, without another delivery and after a
restart too, or with the bundle's next write when a change is waiting for its
quiet time then. `OkfSinkSettings.archives` names the archives that are
written: both (unset), `OKF_ARCHIVES_ZIP`, `OKF_ARCHIVES_WARC` or
`OKF_ARCHIVES_NONE`. A change of it takes effect when a connection's bundle
is next written, so with its next delivery: an archive it does not name is
deleted from the store, and when it names one more, all it names are written,
whatever the interval is.

A bundle whose tree or archives fail to write is tried again after
`first_retry` (10 s), then after twice the wait each time, up to `max_retry`
(15 min), or at once with a delivery that brings other settings or secrets.
Nothing is read or written for it meanwhile, and other connections are not
held up.

**Memory and disk.** Bundles and files are streamed, and zip64 is used where
the zip needs it, so memory does not grow with a connection or a file. A
delivery holds its gRPC message and up to 1 MiB of content; a bundle being
written holds one entry and, in S3, one part
(`S3SinkSettings.part_size_bytes`, 16 MiB, which allows objects of up to
156 GiB). The database holds the bytes of every resource. While a zip is
written, the temporary directory takes about 100 bytes and the path of each
file in it.

## Transport security

The core sends connectors and sinks the secrets of their connections, so
every gRPC server and channel uses TLS and every server authenticates its
callers. `ai.pipestream.server.GrpcTransport` builds them all and reads these
settings once, at start:

| Variable | Default | What it sets |
|---|---|---|
| `GRPC_SECURITY` | `tls` | `tls` or `plaintext`. |
| `GRPC_TLS_CERT_FILE`, `GRPC_TLS_KEY_FILE` | unset | The process's certificate chain (its own certificate first) and private key (unencrypted PKCS#8), as PEM files. A server needs both under TLS. When they are set, the process's channels present them too. |
| `GRPC_TLS_TRUST_FILE` | the JVM's trust, for channels | The PEM certificates of the authorities that sign the servers the process calls and, with client certificates, its callers. Required under TLS with `GRPC_CALL_TOKEN` or `GRPC_TLS_CLIENT_AUTH=require`. |
| `GRPC_TLS_CLIENT_AUTH` | `none` | `require`: a server accepts only callers with a certificate one of those authorities signed. Needs the trust file. |
| `GRPC_AUTH_TOKENS` | unset | The bearer tokens a server accepts, comma-separated. |
| `GRPC_CALL_TOKEN` | unset | The bearer token the process's channels send on every call, as `authorization: Bearer <token>`. Under TLS it needs the trust file. |
| `MCP_HTTP_HOST` | `127.0.0.1` | The address the MCP endpoint binds. The MCP image sets `0.0.0.0`. |
| `MCP_AUTH_TOKENS` | unset | The bearer tokens the MCP endpoint accepts, comma-separated. Required under TLS. |

Under TLS a server does not start without a certificate, nor without
`GRPC_AUTH_TOKENS` or `GRPC_TLS_CLIENT_AUTH=require`; with both, a caller
needs a certificate and a token. A process does not start with a value outside
the table, without a variable another one needs, or with a file it cannot read
or use, and says which variable is at fault. Tokens are visible ASCII without
commas; no token or key is logged.

A call without an accepted token ends with `UNAUTHENTICATED` and the reason
`CALLER_UNAUTHENTICATED`, before its handler runs. Only
`grpc.health.v1.Health` is served without one. Server reflection needs a
token, and so does a client that finds the health service through reflection,
such as `grpcurl`. With `GRPC_TLS_CLIENT_AUTH=require` a health probe needs a
client certificate as well.

### Running the processes together

Each process has a certificate that names the host it is called by, signed by
an authority of the deployment, and each caller has a token of its own:

```
mkdir -p tls
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 365 \
  -subj "/CN=pipestream CA" -addext keyUsage=critical,keyCertSign -keyout tls/ca.key -out tls/ca.pem
for process in core connector sinks mcp; do
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 365 \
    -CA tls/ca.pem -CAkey tls/ca.key -subj "/CN=$process" -addext basicConstraints=critical,CA:FALSE \
    -addext "subjectAltName=DNS:$process,DNS:localhost" -keyout "tls/$process.key" -out "tls/$process.pem"
done
openssl rand -hex 32     # one token for each caller: the core, the sinks, the MCP server, an operator
```

A server accepts the tokens of the processes that call it. All of them have
`GRPC_TLS_TRUST_FILE=tls/ca.pem`, and `GRPC_TLS_CERT_FILE` and
`GRPC_TLS_KEY_FILE` set to their own files:

| Process | `GRPC_AUTH_TOKENS` (its callers) | `GRPC_CALL_TOKEN` |
|---|---|---|
| core | MCP server, sinks, operator | core |
| connector or hook | core; the MCP server, for a connector's tools | its own, if it calls the core |
| sinks | core | sinks (for OKF rules that read content) |
| MCP server | none: it serves no gRPC | MCP server |

The MCP server also has `MCP_AUTH_TOKENS`, the tokens of its HTTP clients.
Then the core reaches the others once they are registered:

```
grpcurl -cacert tls/ca.pem -H "authorization: Bearer $OPERATOR_TOKEN" \
  -d '{"endpoint": "connector:9095"}' core:9098 ai.pipestream.integration.v1.CatalogService/RegisterConnector
grpcurl -cacert tls/ca.pem -H "authorization: Bearer $OPERATOR_TOKEN" \
  -d '{"endpoint": "sinks:9099"}' core:9098 ai.pipestream.integration.v1.CatalogService/RegisterSink
```

A process sends its one call token to every server it calls, and the core
calls whatever endpoint is registered. The trust file decides which servers
those can be, so under TLS a process with a call token does not start without
one. Set it to an authority of the deployment: every server with a certificate
it signed is trusted with the token. The same holds for
`GRPC_TLS_CLIENT_AUTH=require`: every certificate the authority signs is let
in. Certificates used with it must be valid for both server and client
authentication, or name no extended key usage.

### Changing a token or a certificate

Settings and files are read at start, so each step is a restart:

1. Add the new token to `GRPC_AUTH_TOKENS` of every server the caller calls,
   next to the old one.
2. Set the caller's `GRPC_CALL_TOKEN` to the new token.
3. Remove the old token from the servers.

`MCP_AUTH_TOKENS` works the same way for the clients of the MCP endpoint. A
certificate is replaced by restarting its process; to change the authority,
put both in the trust files first.

While a server does not accept the core's token, runs on that connector fail
with its `UNAUTHENTICATED`, and deliveries to that sink stay due: the binding
is paused, with a warning in the log and the failure in
`EntityService.ListSinkBindingStates`, and goes on once the token is accepted. A
certificate that is not accepted looks like a server that is down
(`UNAVAILABLE`): an Extract run fails, and watch runs and deliveries are tried
again until the certificate is accepted.

### Plaintext

`GRPC_SECURITY=plaintext` turns TLS off for the servers and channels of the
process and for its MCP endpoint, and lets them start without tokens; tokens
that are set are still asked for and sent. It is for tests, for a run on one
machine, and for a network that encrypts and authenticates by itself, such as
a service mesh. Anything else that reads the network reads the secrets. Both
ends of a connection need the same choice. Tests choose it by name:

```java
GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext"))
```

## Message size

The core, the sinks and the MCP server build every gRPC server and channel
through `ai.pipestream.server.GrpcTransport`, and a connector is meant to do
the same. It also sets how large a message may be:

```
GRPC_MAX_MESSAGE_BYTES=67108864     # unset: 2147483647, the largest message gRPC carries
```

It is the largest message the process accepts: an entity envelope, a change,
a delivery or a frame of content. A process does not start with a value that
is not a whole number from 1 to 2147483647. Set it from the memory each
process has: a message is held whole while it is read.

Every channel sends its limit in the request header
`pipestream-max-message-bytes`. A connector that installs `EntitySizeGuard`
on its `ConnectorService` sends an entity over the smaller of that limit and
its own as an entity error with reason `ENTITY_TOO_LARGE`, so the pass goes on
and the run's log names the entity, its size and the limit. The markers of the
entity's scope and of the pass do not count it as an entity. A frame that
arrives too large all the same fails the run. A delivery over the sink's limit
fails for that row and binding, and the binding goes on with the next row.

gRPC has no code of its own for a message over the limit: a library answers
RESOURCE_EXHAUSTED, which the core otherwise tries again, with a text. The core
knows the texts of grpc-java, the gRPC C core (C++, Python, Ruby), grpc-go,
grpc-js, grpc-dotnet, grpc-swift and connect-go. A sink on another library
answers a delivery it can never take with another code, such as
FAILED_PRECONDITION.

## Core process

`grpc-integration-host` serves the catalog, the entity facade and the
ledger of `ai.pipestream.integration.v1` on one port. The catalog and the
entity facade write to the ledger through `LedgerWriteService` inside the
process; it is on no port.

```
INTEGRATION_GRPC_PORT=9098                                  # default 9098
INTEGRATION_LEDGER_JDBC_URL=jdbc:sqlite:/data/ledger.db     # unset: in memory
INTEGRATION_LEDGER_BATCH_SIZE=500                           # default 500
INTEGRATION_CATALOG_JDBC_URL=jdbc:sqlite:/data/catalog.db   # unset: in memory
INTEGRATION_RUN_JDBC_URL=jdbc:sqlite:/data/runs.db          # unset: in memory
INTEGRATION_RUN_LOG_FRAMES=1000000                          # default 1000000
INTEGRATION_RUN_RETENTION_SECONDS=604800                    # default 604800 (7 days)
INTEGRATION_DELIVERIES_IN_FLIGHT=16                         # default 16
INTEGRATION_PAYLOAD_JDBC_URL=jdbc:sqlite:/data/payloads.db  # unset: in memory
INTEGRATION_SECRET_KEY=<32 random bytes, base64>            # required
GRPC_TLS_CERT_FILE=tls/core.pem                             # required, with the key (see Transport security)
GRPC_TLS_KEY_FILE=tls/core.key
GRPC_TLS_TRUST_FILE=tls/ca.pem                              # signs the connectors', hooks' and sinks' certificates
GRPC_AUTH_TOKENS=<token>,<token>                            # required: who may call
GRPC_CALL_TOKEN=<the core's token>                          # sent to connectors, hooks and sinks
GRPC_MAX_MESSAGE_BYTES=67108864                             # unset: no limit (see Message size)
./gradlew :grpc-integration-host:run
```

On one machine, `GRPC_SECURITY=plaintext` takes the place of the certificate
and the tokens.

`INTEGRATION_LEDGER_BATCH_SIZE` is the most rows the ledger reads or changes
while other calls to it wait. It is also the page size of `ListAssets` and
`ListAssetRevisions` when a request names none, and the largest page of
`ListUndelivered`.

`INTEGRATION_RUN_LOG_FRAMES` is how many of its newest frames each run's log
keeps. Older ones are pruned as the run logs more: `Run.first_sequence`
is the oldest frame left, and a `WatchRun` from before it is refused with
OUT_OF_RANGE / `RUN_LOG_PRUNED`.

`INTEGRATION_RUN_RETENTION_SECONDS` is how long the core keeps runs. An ended
run is removed that long after it ended, with its log and the scope markers of
its passes; naming it then answers NOT_FOUND. Of a run that goes on, such as a
watch run, the frames logged longer ago are removed, all but the newest, and
the markers of the passes that ended longer ago, so those can no longer be
reconciled by `ReconcileEntities`. A run resumes from the checkpoint in the
ledger, which this leaves alone. SQLite uses the space again for what comes
next; the file does not shrink.

`INTEGRATION_DELIVERIES_IN_FLIGHT` is how many deliveries of one sink binding
may wait for their answers at once. A sink that reads the bytes of an entity
reads that many at once through the core and its connector, so the source sees
as many requests side by side. 1 delivers one row after another.

The catalog seals the secrets of connections and sink bindings with
`INTEGRATION_SECRET_KEY` (AES-256-GCM); it never returns them. The process
does not start without the key, or with a port that is not a whole number
from 0 to 65535, or with a ledger batch size, a number of run log frames, a run
retention or a number of deliveries in flight that is not a whole number of 1
or more, or with a transport setting it cannot use.

## MCP (Streamable HTTP)

One server, one `/mcp` endpoint, MCP Java SDK 2.2.0 (spec 2025-11-25) on
the same shaded Netty as the gRPC processes. Tool handlers run on virtual
threads and consume the streaming gRPC RPCs, returning a bounded JSON
summary.

Core tools call the core process (`grpc-integration-host`) on
`INTEGRATION_GRPC_TARGET`, default `localhost:9098`: one tool per rpc of
`CatalogService`, `EntityService` and `LedgerService`, named after the
service and the rpc (`catalog_create_connection`, `catalog_put_sink_binding`,
`entity_start_extract`, `entity_watch_run`, `ledger_list_assets`, ...).
`LedgerWriteService` has no tools. A tool's arguments are the request in
proto3 JSON and its input schema is generated from the contract, with the
proto comments as descriptions (the api jar ships its descriptor set with
source info). It answers the response in proto3 JSON. `Any` fields
(connection and binding settings and secrets, payloads, custom action
requests) are read and printed with the types the connectors, hooks and
sinks registered in the catalog, as `{"@type": "type.googleapis.com/<type>",
...}`. A server-streaming rpc answers `{"frames": [...], "complete": ...}`,
reading up to `maxFrames` (default 200) for up to `waitSeconds` (default
30). A failed call is an error result with the status code, its
description and its details. `app_status` reports the targets.

Source tools come from `McpToolProvider` jars on the classpath. The
server dials one channel per provider, to the provider's target
variable (`CONFLUENCE_GRPC_TARGET`, `MICROSOFT_GRPC_TARGET`, ...), and
`app_status` reports each as `<name>Target`. A deployment that wants
Confluence and Microsoft tools puts `grpc-mcp` plus `grpc-confluence-mcp`
and `grpc-microsoft-mcp` (and their runtime dependencies) on one
classpath.

```
MCP_HTTP_HOST=127.0.0.1                 # default 127.0.0.1: this machine alone reaches it
MCP_PORT=8090                           # default 8090
MCP_AUTH_TOKENS=<token>,<token>         # required: the clients of the endpoint
INTEGRATION_GRPC_TARGET=localhost:9098
GRPC_TLS_CERT_FILE=tls/mcp.pem          # required, with the key: the endpoint is HTTPS with it
GRPC_TLS_KEY_FILE=tls/mcp.key
GRPC_TLS_TRUST_FILE=tls/ca.pem          # signs the core's and the connectors' certificates
GRPC_CALL_TOKEN=<the MCP server's token>
GRPC_MAX_MESSAGE_BYTES=67108864         # unset: no limit (see Message size)
./gradlew :grpc-mcp:run
```

A client connects to `https://<host>:8090/mcp` and sends
`Authorization: Bearer <token>` on every request; without an accepted token it
gets 401. `GRPC_SECURITY=plaintext` makes the endpoint plain HTTP and lets it
start without tokens.

### Connector jars in the image

`Dockerfile.mcp` runs `java -cp /opt/mcp/lib/*:/opt/mcp/ext/*`: `lib/` is
grpc-mcp's own runtime and comes first, so a connector's tool jars in
`/opt/mcp/ext` run on this core's protobuf-java, grpc, MCP SDK and Jackson,
not on the versions they were built with. A jar there must be generated
with protoc no newer than the core's protobuf-java (4.36.2) and
protoc-gen-grpc-java no newer than the core's grpc (1.86.0), and compiled
against mcp-core no newer than the core's (2.2.0). Protobuf generated
classes check their runtime when they load: with newer gencode the class
fails to initialize with `ProtobufRuntimeVersionException`, `tools/list`
still answers, and the first `tools/call` that touches the message hangs
until the client times out.

The core's library modules publish `io.grpc:grpc-bom`,
`com.google.protobuf:protobuf-bom`, `io.modelcontextprotocol.sdk:mcp-bom`
and `io.projectreactor:reactor-bom` as `api` platforms, so a Gradle
consumer's own modules of those families resolve to the core's release (or
newer, if the consumer asks for newer). The Jackson platform (2.23.0) is
on `implementation`, which Gradle publishes in the runtime variant only:
a Gradle consumer's runtime classpath gets the Jackson 2.23.0 constraints,
its compile classpath does not, so its own Jackson API (and that API's
deprecations) stays at the version it declares.

In the image, Jackson 2 classes in `lib/` (2.23.0) win over the same
classes in `ext/`, so a connector built against a newer Jackson 2 runs on
2.23.0. A Jackson module that only `ext/` has (a datatype or dataformat
module, for example) loads from `ext/` and runs against `lib/`'s
jackson-databind 2.23.0; if that module is newer than 2.23 it can call
databind API that 2.23.0 lacks. Keep such modules at the core's Jackson
release. Jackson 3 (`tools.jackson`) is a separate package and is not
affected.

`scripts/mcp-image-tool-call.sh IMAGE EXT_DIR TOOL [ARGUMENTS_JSON]` runs an
image with a directory of tool jars in `/opt/mcp/ext`, lists the tools and
calls one, and fails when the call does not answer or the server log shows
a class initialization or linkage error.

Secrets are write-only: the catalog never returns them, so no tool shows
one.

## Proto lint (Buf)

`grpc-integration-api`, `grpc-okf` and `grpc-integration-sinks` lint with Buf **STANDARD** plus
**COMMENTS**. Codegen stays `protoc` via the Gradle protobuf plugin; Buf is
lint-only. `buf.lock` pins the `buf.build/googleapis/googleapis` module
that `google/rpc/status.proto` comes from.

```
buf lint
```

## Build and tests

Java 25 toolchain. `./gradlew build` runs the unit suite and javadoc
(`-Xdoclint:all -Xwerror` on handwritten API). Every compiler warning
(`-Xlint:all -Werror`) and every Gradle deprecation
(`org.gradle.warning.mode=fail`) fails the build.

`scripts/stores-test.sh` runs the S3, Kafka and OKF sinks, alone and behind the
core, against RustFS and Apache Kafka, which it starts with
`compose/stores.yml` and removes at the end. It needs Docker; CI runs it on
every pull request.

## Docker

```
docker build -t grpc-integration -f Dockerfile.integration .
docker build -t grpc-mcp -f Dockerfile.mcp .
docker build -t grpc-integration-sinks -f Dockerfile.sinks .
```

The images run as user 65532, so what they write to must be writable by it.
An OKF sink needs a volume for its database, the rule files, and a volume or
bucket for the bundles:

```
docker run -p 9099:9099 -v okf-state:/data -v okf-bundles:/bundles -v ./plugins:/plugins:ro -v ./tls:/tls:ro \
  -e SINK_ID=okf -e SINK_PLUGIN_DIR=/plugins -e SINK_STATE_JDBC_URL=jdbc:sqlite:/data/okf.db \
  -e SINK_SECRET_KEY="$OKF_SECRET_KEY" -e INTEGRATION_GRPC_TARGET=core:9098 \
  -e GRPC_TLS_CERT_FILE=/tls/sinks.pem -e GRPC_TLS_KEY_FILE=/tls/sinks.key -e GRPC_TLS_TRUST_FILE=/tls/ca.pem \
  -e GRPC_AUTH_TOKENS="$CORE_TOKEN" -e GRPC_CALL_TOKEN="$SINKS_TOKEN" \
  grpc-integration-sinks
```

`core` is the host the core's certificate names. The key file must be readable
by user 65532. `scripts/container-smoke.sh {integration|sinks|mcp} IMAGE`
starts an image this way, with a certificate and a token of its own, and
checks that it answers.

A new named volume belongs to root; hand it over once with
`docker run --rm -v okf-state:/data -v okf-bundles:/bundles busybox chown 65532:65532 /data /bundles`.

### The core, the OKF sink and a connector together

`compose/compose.yml` runs the three as services `core`, `sinks` and
`connector` on one network, under TLS, each with a certificate for its service
name and `localhost` from a throwaway authority, and with a token for each
caller:

```
compose/new-stack.sh /tmp/stack        # tls/, bundles/ and stack.env: tokens and sealing keys
CORE_IMAGE=grpc-integration SINKS_IMAGE=grpc-integration-sinks CONNECTOR_IMAGE=<the connector's image> \
  OKF_RULES_DIR=<the directory of the connectors' OKF rule files> \
  docker compose --env-file /tmp/stack/stack.env -f compose/compose.yml up -d --wait
```

The certificates are made when the stack starts and are valid for two days.
The core answers on `127.0.0.1:9098` (`CORE_PORT` sets another port) to a
caller that trusts `/tmp/stack/tls/ca.pem` and sends `OPERATOR_TOKEN` of
`stack.env`; it reaches the others as `connector:<port>` and `sinks:9099` once
they are registered. A sink binding whose filesystem store has the root
`/bundles` writes to `/tmp/stack/bundles`. The connector gets its certificate
at `/tls` and the core's token in `GRPC_AUTH_TOKENS`; what else it needs comes
from a second `-f` file of its own repository. The core and the sink keep
their databases in volumes of the stack, which `docker compose down -v`
removes. The keys and the bundles belong to user 65532.

`CORE_MAX_MESSAGE_BYTES` and `SINKS_MAX_MESSAGE_BYTES` set
`GRPC_MAX_MESSAGE_BYTES` of the core and of the sinks. With
`--profile stuck-sink` a second sink runs as `stuck-sink:9099`
(`SINK_ID=filesystem`; the root `/bundles` of its store is
`/tmp/stack/stuck`). `docker compose pause stuck-sink` freezes it, so that it
accepts connections and answers nothing, and `unpause` lets it go on: a
binding on it shows what the core does with a sink that hangs, and
`EntityService.ListSinkBindingStates` how that binding stands.

The MCP image puts `/opt/mcp/lib/*` and `/opt/mcp/ext/*` on the
classpath. Add connector tool jars to `/opt/mcp/ext` in a derived image
or a mount.
