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
| `grpc-integration-ledger` | | The contract's two ledger services (`LedgerService`, `LedgerWriteService`) as a library that `grpc-integration-host` serves. The ledger is kept in memory or in SQLite (`Ledger.open("jdbc:sqlite:<file>")`); in SQLite it survives a restart. `ListUndelivered` reads a connection's rows by row version from the position up to which the ledger last found none due for the binding, a bounded number per call. |
| `grpc-integration-catalog` | | The contract's `CatalogService` as a library that `grpc-integration-host` serves: connector, hook and sink registrations read from `Describe`, sink bindings, transforms, connections and the retained schema fingerprints, kept in memory or in SQLite (`Catalog.builder().jdbc("jdbc:sqlite:<file>")`). Secrets are stored sealed (`AesGcmSeal`, AES-256-GCM under a key the host supplies). `PutTransform` compiles a definition with the `TransformCompiler` the catalog is built with before it stores it; the host supplies `CelTransformCompiler` of `grpc-integration-entity`. |
| `grpc-integration-entity` | | The contract's `EntityService` as a library: it resolves a saved connection from the catalog (secrets included, for the connector alone), runs the PRE hooks registered around the action and calls the connector. Serves `ListActions`, `ProbeConnection`, `DiscoverEntities`, `FetchEntity`, `ReadContent`, `WriteEntity`, `InvokeEntityAction`, runs (`StartExtract`, `StartWatch`, `GetRun`, `ListRuns`, `WatchRun`, `CancelRun`), `ReconcileEntities`, `ReconcileEntityScope`, `GetLineage`, `MapEntity` and `ProjectEntity`. A pass begins on the ledger, records every change, marks the rows of entity errors seen, reconciles the scopes listed in full when asked or reswept (and, on a watch run with `full_pass_interval`, after a full pass), and merges its cursors into the checkpoint. A scope whose marker carries a cursor (`ScopeCompleted.cursor`) is reconciled and its cursor merged at the marker, so a pass that fails or is cancelled later keeps the scopes it finished; the rest follows at the end of the pass. Where each pass began and its scope markers are kept with the run, so `ReconcileEntities` and `ReconcileEntityScope` can reconcile what a run (or one pass of a watch run) listed in full later, after the PRE hooks on RECONCILE. `GetLineage` walks the `derived_from` edges of recorded revisions up- or downstream, at most 100 hops deep. A watch run keeps the connector's `WatchChanges` open, acks every frame once recorded, records each pass under its own id (`<run>-pass-<n>`) and opens the stream again from the stored cursors after UNAVAILABLE or RESOURCE_EXHAUSTED and when a scope it covers is deleted; a frame larger than the core accepts fails the run. Runs and their logs are kept in memory or in SQLite (`INTEGRATION_RUN_JDBC_URL`); a run left RUNNING by a stopped process starts again when the next one starts, from the stored cursor of each scope it had finished. It records what a connector emits on the ledger: it checks each entity against its kind, sets the fingerprint (and the revision when the source has none), stores write receipts and marks the echo of a write as `self_write`. The current envelope of every row it writes, payload included, is kept in the payload store (`INTEGRATION_PAYLOAD_JDBC_URL`, memory or SQLite), and a new revision or a delete of an access control refreshes the access of the rows it guards (`RefreshAccess`). POST hooks registered on EXTRACT run on every recorded connector change of a run or a custom action (not on self_write or access_only changes, and once per revision and hook version, per content revision when content_keyed); their outputs are recorded with lineage under a guard on the source, the hook's earlier outputs from that entity which the run did not emit again are deleted (found through `ListAssets` `derived_from` and `producer_id`), and the completed run is kept in `Asset.hook_runs`. A failed hook fails the run or the action unless its failure policy is CONTINUE. An action called with a hook's chain token (`x-integration-hook-chain`) is refused with `HOOK_REENTRANT`. `ReadContent` streams the content bytes of a recorded revision as a header and chunks, with `offset` and `length`: bytes recorded inline come from the payload store, any other content from the connector's `Fetch`, one frame at a time at the reader's pace. A revision that is no longer the row's current one is read only for a kind with `supports_revision_fetch`; when the connector's envelope is neither the revision asked for nor the same content (`content_revision_id` or SHA-256), the read answers `CONTENT_UNAVAILABLE`, and bytes that do not match the count or digest the connector declared answer DATA_LOSS. A read by claim check (`reference`) is the read of the revision the claim check names. The core puts one in `Content.reference` of every entity it records with content by reference, in place of the locator the connector sent, which is neither stored nor passed on; it stores no fetched bytes, and a reference that is no claim check answers INVALID_ARGUMENT. Entities passed on without being recorded (`DiscoverEntities`, `FetchEntity`) carry no reference, and a hook's output may only copy the one of its subject. `ReadContent` runs no hook, and a hook may call it. `MapEntity` and `ProjectEntity` apply a transform of the catalog to one recorded revision, after the PRE hooks on MAP or PROJECT: a mapping is compiled with protomolt's CEL mapper (`fan_out`, `id`, filters and selectors are CEL over `source`, `target`, `envelope` and `item`; text rules are the mapper's grammar) and gives one output per `fan_out` element, a projection runs protomolt's `MessageProjection` over the projection options of the output type and gives one output under the source's native id. The types come from the definition's own descriptor set and the registered ones, never from generated classes. The input envelope comes from the payload store, or from the connector's `Fetch` when the store does not hold the revision in full (`CONTENT_UNAVAILABLE` for a past revision of a kind without `supports_revision_fetch`, and for a derived input). Each output is a derived entity under the transform's id and the input's connection, with its lineage (`derived_from` the input revision, `producer_version` the transform's fingerprint), the access of the input and a revision computed from the lineage, so mapping a revision again is a replay. With `record` the outputs are recorded under a guard on the input row and the transform's earlier outputs of that entity which it did not emit again are deleted; without it nothing is stored, and an inline definition or envelope is accepted. Every output is built before any is recorded: an input the transform fails on answers FAILED_PRECONDITION and records nothing. A definition that does not compile is INVALID_ARGUMENT, at `PutTransform` and inline. Once started, it delivers the recorded rows to the sinks bound in the catalog (`SinkService.Deliver`), each binding on a worker of its own with one delivery in flight: the rows due for the binding (`LedgerService.ListUndelivered`) oldest row version first, a derived row only once its sources are no longer due, with the binding's settings and secrets, the last acknowledged accession as `base`, the sources' accessions and, for a binding with `resolve_access`, the guarding access-control entities. Each outcome is recorded (`RecordDelivery`); UNAVAILABLE and RESOURCE_EXHAUSTED pause the binding with backoff, and so does an answer that does not come within the binding's `delivery_timeout` (10 minutes when unset), whose stream is cancelled; any other status, and a delivery larger than the sink accepts, fails the delivery for good. A row whose envelope is not in the payload store is fetched again through the connector and recorded (NOT_FOUND as a delete). The stale access of a connection a `resolve_access` binding delivers is refreshed when a run starts and when the process starts. |
| `grpc-integration-host` | 9098 | The core process: `CatalogService`, `EntityService`, `LedgerService` and `LedgerWriteService` on one port, with health and reflection. |
| `grpc-integration-sinks` | 9099 | The platform's own sinks, one per process (`SINK_ID` = `filesystem`, `s3`, `kafka` or `okf`; `SINK_GRPC_PORT`; `GRPC_MAX_MESSAGE_BYTES`), registered with `CatalogService.RegisterSink`. Each delivery is written as an `ai.pipestream.integration.sinks.v1.SinkRecord` (the change, and the guarding access controls for a `resolve_access` binding). The filesystem and S3 sinks keep the latest record of each entity at `{prefix}/{connector}/{connection}/{kind}/{native_id}.pb` (a delete replaces it with the delete) through the output SPI; the Kafka sink sends one record per delivery keyed by the asset id, through an idempotent producer with `acks=all`. Settings and secrets are typed per binding (`FilesystemSinkSettings`, `S3SinkSettings` and `S3SinkSecrets`, `KafkaSinkSettings` and `KafkaSinkSecrets`). The OKF sink maps each delivered entity to an `ai.pipestream.okf.v1.OkfEntry` with its connector's CEL rules and keeps the latest entry of each entity in SQLite and brings one OKF v0.2 bundle per connection up to date in a directory or bucket (see [OKF and WARC](#okf-and-warc)). Write failures that may pass answer `UNAVAILABLE`, so the core sends them again; the rest fail the delivery for good. |
| `grpc-okf` | | Writer for Open Knowledge Format v0.2 bundles and a sibling WARC 1.1 archive, the `ai.pipestream.okf.v1` protos (`OkfEntry`, `OkfMapping`) and the CEL rules engine that maps entities to entries (`OkfRules`, `OkfRuleFiles`). Test fixtures write a bundle to memory and parse its WARC. |
| `grpc-output-spi` | | `OutputStore` (a directory, a bucket), the `OutputObject`s streamed to it and their keys (`ObjectKeys`). An object is there whole or not at all. |
| `grpc-output-filesystem` | | `OutputStore` under a local directory: each file is written under `.partial/`, synced and renamed into place. |
| `grpc-output-s3` | | `OutputStore` in an S3 bucket under a prefix. An object larger than one part (16 MiB unless configured) is a multipart upload that holds one part in memory and is aborted when it fails. |
| `grpc-mcp` | 8090 | The one combined Streamable HTTP MCP server. Core tools plus every `McpToolProvider` on the classpath. |
| `grpc-server-support` | | The gRPC pieces every process shares. `GrpcTransport` builds every server and channel (see [Message size](#message-size)). A connector process installs the rest: `EntitySizeGuard` sends a change too large for the caller as an entity error, `FlowControlInterceptor` makes each server-streaming send wait until the client is ready, and fails it with `CANCELLED` once the call is cancelled. `WriteStream` runs the frames of one `ConnectorService.Write` call (uploads, dependencies, concurrency) over a connector's `WriteTarget`; `WriteDedupe` keeps idempotency keys in memory. `WatchStream` runs one `ConnectorService.WatchChanges` call (open, acks, sequences, when passes run and from which cursors) over a connector's `WatchSource` (its passes and the upstream events between them). |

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
`bundle.zip` and `bundle.warc.gz` beside it. WARC is a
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
rules read content gets it inline or through the core's
`EntityService.ReadContent`, by the claim check of the delivered entity; a
refused read fails the delivery with the core's status.

**When and what is written.** A bundle is written once its connection's
deliveries have been quiet for `OkfSinkSettings.quiet` (30 s), or have kept
coming for `max_delay` (10 min). In the tree only the concept files that
changed are written, then the indexes, skills, collection page and log, and
`index.md` last; files that belong to no entity any more are removed after
that. The zip and the WARC follow, each written whole and replaced at once.
Everything is written again when the binding's store changes, with the next
delivery of each connection; what is at the old place stays there. A bundle
that fails to write is tried again after `first_retry` (10 s), then after
twice the wait each time, up to `max_retry` (15 min), or at once with a
delivery that brings other settings or secrets. Nothing is read or written
for it meanwhile, and other connections are not held up.

**Memory and disk.** Bundles and files are streamed, and zip64 is used where
the zip needs it, so memory does not grow with a connection or a file. A
delivery holds its gRPC message and up to 1 MiB of content; a bundle being
written holds one entry and, in S3, one part
(`S3SinkSettings.part_size_bytes`, 16 MiB, which allows objects of up to
156 GiB). The database holds the bytes of every resource. While a zip is
written, the temporary directory takes about 100 bytes and the path of each
file in it.

## Message size

The core, the sinks and the MCP server build every gRPC server and channel
through `ai.pipestream.server.GrpcTransport`, and a connector is meant to do
the same. It reads one setting:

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
and the run's log names the entity, its size and the limit. A frame that
arrives too large all the same fails the run. A delivery over the sink's limit
fails for that row and binding, and the binding goes on with the next row.

## Core process

`grpc-integration-host` serves the catalog, the entity facade and the
ledger of `ai.pipestream.integration.v1` on one port. The catalog reaches the
ledger through `LedgerWriteService` inside the process.

```
INTEGRATION_GRPC_PORT=9098                                  # default 9098
INTEGRATION_LEDGER_JDBC_URL=jdbc:sqlite:/data/ledger.db     # unset: in memory
INTEGRATION_CATALOG_JDBC_URL=jdbc:sqlite:/data/catalog.db   # unset: in memory
INTEGRATION_RUN_JDBC_URL=jdbc:sqlite:/data/runs.db          # unset: in memory
INTEGRATION_PAYLOAD_JDBC_URL=jdbc:sqlite:/data/payloads.db  # unset: in memory
INTEGRATION_SECRET_KEY=<32 random bytes, base64>            # required
GRPC_MAX_MESSAGE_BYTES=67108864                             # unset: no limit (see Message size)
./gradlew :grpc-integration-host:run
```

The catalog seals the secrets of connections and sink bindings with
`INTEGRATION_SECRET_KEY` (AES-256-GCM); it never returns them. The process
does not start without the key, or with a port that is not a whole number
from 0 to 65535, or with a message limit it cannot use.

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
server dials one plaintext channel per provider, to the provider's target
variable (`CONFLUENCE_GRPC_TARGET`, `MICROSOFT_GRPC_TARGET`, ...), and
`app_status` reports each as `<name>Target`. A deployment that wants
Confluence and Microsoft tools puts `grpc-mcp` plus `grpc-confluence-mcp`
and `grpc-microsoft-mcp` (and their runtime dependencies) on one
classpath.

```
MCP_PORT=8090
INTEGRATION_GRPC_TARGET=localhost:9098
GRPC_MAX_MESSAGE_BYTES=67108864     # unset: no limit (see Message size)
./gradlew :grpc-mcp:run
```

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
docker run -p 9099:9099 -v okf-state:/data -v okf-bundles:/bundles -v ./plugins:/plugins:ro \
  -e SINK_ID=okf -e SINK_PLUGIN_DIR=/plugins -e SINK_STATE_JDBC_URL=jdbc:sqlite:/data/okf.db \
  -e SINK_SECRET_KEY="$OKF_SECRET_KEY" -e INTEGRATION_GRPC_TARGET=host.docker.internal:9098 \
  grpc-integration-sinks
```

A new named volume belongs to root; hand it over once with
`docker run --rm -v okf-state:/data -v okf-bundles:/bundles busybox chown 65532:65532 /data /bundles`.

The MCP image puts `/opt/mcp/lib/*` and `/opt/mcp/ext/*` on the
classpath. Add connector tool jars to `/opt/mcp/ext` in a derived image
or a mount.
