# grpc-integration

The shared, source-neutral core of the ai.pipestream gRPC connectors. It
holds everything a connector needs that is not about one upstream API:
the sync ledger and connection catalog, the output SPI with its
filesystem and S3 stores, the Open Knowledge Format / WARC writer, the
combined MCP server, and the Kafka Connect scaffolding.

Connectors live in their own repositories and consume these modules as
Maven dependencies:

| Repository | Connector |
|---|---|
| [grpc-confluence](https://github.com/ai-pipestream/grpc-confluence) | Confluence Cloud REST v2 as gRPC |
| [grpc-microsoft](https://github.com/ai-pipestream/grpc-microsoft) | Microsoft Graph sites, drives, and files as gRPC, plus the Copilot (GCA) connector |

Nothing here imports a source API or a source proto. Sources plug in
through `ServiceLoader` seams (see [Extension points](#extension-points)).

See [docs/architecture.md](docs/architecture.md) for process topology and
[CONTRIBUTING.md](CONTRIBUTING.md) for the lint bar.

## Modules

Group `ai.pipestream.integration`, version `0.1.0-SNAPSHOT`.

| Module | Port | What it is |
|---|---|---|
| `grpc-sync-api` | | Ledger and connection catalog proto contract (`ai.pipestream.sync.v1`). |
| `grpc-integration-api` | | Connector platform proto contract (`ai.pipestream.integration.v1`): entity envelope, connector, hook, sink, ledger, catalog and the per-entity facade. The ledger part is served by `grpc-integration-ledger` and the catalog part by `grpc-integration-catalog`; the rest is contract only. |
| `grpc-integration-ledger` | | The contract's two ledger services (`LedgerService`, `LedgerWriteService`) as a library that `grpc-integration-host` serves. The ledger is kept in memory or in SQLite (`Ledger.open("jdbc:sqlite:<file>")`); in SQLite it survives a restart. |
| `grpc-integration-catalog` | | The contract's `CatalogService` as a library that `grpc-integration-host` serves: connector, hook and sink registrations read from `Describe`, sink bindings, transforms, connections and the retained schema fingerprints, kept in memory or in SQLite (`Catalog.builder().jdbc("jdbc:sqlite:<file>")`). Secrets are stored sealed (`AesGcmSeal`, AES-256-GCM under a key the host supplies). `PutTransform` needs a `TransformCompiler`, and none is in this repository yet. |
| `grpc-integration-entity` | | The contract's `EntityService` as a library: it resolves a saved connection from the catalog (secrets included, for the connector alone), runs the PRE hooks registered around the action and calls the connector. Serves `ListActions`, `ProbeConnection`, `DiscoverEntities`, `FetchEntity`, `WriteEntity`, `InvokeEntityAction` and runs (`StartExtract`, `StartWatch`, `GetRun`, `ListRuns`, `WatchRun`, `CancelRun`); the other rpcs answer UNIMPLEMENTED until they are built. A pass begins on the ledger, records every change, marks the rows of entity errors seen, reconciles the scopes listed in full when asked or reswept (and, on a watch run with `full_pass_interval`, after a full pass), and merges its cursors into the checkpoint. A watch run keeps the connector's `WatchChanges` open, acks every frame once recorded, records each pass under its own id (`<run>-pass-<n>`) and opens the stream again from the checkpoint after UNAVAILABLE or RESOURCE_EXHAUSTED and when a scope it covers is deleted. Runs and their logs are kept in memory or in SQLite (`INTEGRATION_RUN_JDBC_URL`); a run left RUNNING by a stopped process starts again when the next one starts. It records what a connector emits on the ledger: it checks each entity against its kind, sets the fingerprint (and the revision when the source has none), stores write receipts and marks the echo of a write as `self_write`. The current envelope of every row it writes, payload included, is kept in the payload store (`INTEGRATION_PAYLOAD_JDBC_URL`, memory or SQLite), and a new revision or a delete of an access control refreshes the access of the rows it guards (`RefreshAccess`). POST hooks registered on EXTRACT run on every recorded connector change of a run or a custom action (not on self_write or access_only changes, and once per revision and hook version, per content revision when content_keyed); their outputs are recorded with lineage under a guard on the source, the hook's earlier outputs from that entity which the run did not emit again are deleted (found through `ListAssets` `derived_from` and `producer_id`), and the completed run is kept in `Asset.hook_runs`. A failed hook fails the run or the action unless its failure policy is CONTINUE. An action called with a hook's chain token (`x-integration-hook-chain`) is refused with `HOOK_REENTRANT`. Once started, it delivers the recorded rows to the sinks bound in the catalog (`SinkService.Deliver`, one delivery in flight per binding): the rows due for each binding (`UndeliveredFilter`), a derived row only once its sources are no longer due, with the binding's settings and secrets, the last acknowledged accession as `base`, the sources' accessions and, for a binding with `resolve_access`, the guarding access-control entities. Each outcome is recorded (`RecordDelivery`); UNAVAILABLE and RESOURCE_EXHAUSTED pause the binding with backoff, any other status fails the delivery for good. A row whose envelope is not in the payload store is fetched again through the connector and recorded (NOT_FOUND as a delete). The stale access of a connection a `resolve_access` binding delivers is refreshed when a run starts and when the process starts. |
| `grpc-integration-host` | 9098 | The core process: `CatalogService`, `EntityService`, `LedgerService` and `LedgerWriteService` on one port, with health and reflection. |
| `grpc-sync-service` | 9097 | Asset ledger plus `ConnectionService`. Memory or SQLite. |
| `grpc-integration-sinks` | 9099 | The platform's own sinks, one per process (`SINK_ID` = `filesystem`, `s3`, `kafka` or `okf`; `SINK_GRPC_PORT`), registered with `CatalogService.RegisterSink`. Each delivery is written as an `ai.pipestream.integration.sinks.v1.SinkRecord` (the change, and the guarding access controls for a `resolve_access` binding). The filesystem and S3 sinks keep the latest record of each entity at `{prefix}/{connector}/{connection}/{kind}/{native_id}.pb` (a delete replaces it with the delete) through the output SPI; the Kafka sink sends one record per delivery keyed by the asset id, through an idempotent producer with `acks=all`. Settings and secrets are typed per binding (`FilesystemSinkSettings`, `S3SinkSettings` and `S3SinkSecrets`, `KafkaSinkSettings` and `KafkaSinkSecrets`). The OKF sink maps each delivered entity to an `ai.pipestream.okf.v1.OkfEntry` with its connector's CEL rules and keeps the latest entry of each entity (in memory, or in SQLite at `SINK_STATE_JDBC_URL`) and writes one OKF v0.2 bundle per connection (`okf/` tree, `bundle.zip`, `bundle.warc.gz`) at `{prefix}/{connector}/{connection}` in a directory or bucket once the connection's deliveries are quiet (`OkfSinkSettings.quiet`, 30 s) or have waited `max_delay` (10 min); the rules are the connectors' rule files in `SINK_PLUGIN_DIR` (required; see OKF rule files below), a delivery the rules cannot map answers `INVALID_ARGUMENT`, a connector with no rule file answers `FAILED_PRECONDITION`, and a deleted entity stays as a deprecated concept. Write failures that may pass answer `UNAVAILABLE`, so the core sends them again; the rest fail the delivery for good. |
| `grpc-okf` | | Writer for Open Knowledge Format v0.2 bundles and a sibling WARC 1.1 archive. Sources plug in through `OkfCatalogSource`. Test fixtures carry a WARC parser. |
| `grpc-output-spi` | | Output seam. Pick a store (filesystem, S3) and formats (OKF, protobuf, JSON, plus source formats). |
| `grpc-output-filesystem` | | Writes artifacts to a local directory. |
| `grpc-output-s3` | | Writes artifacts to S3 under the source's path keys. |
| `grpc-mcp` | 8090 | The one combined Streamable HTTP MCP server. Core tools plus every `McpToolProvider` on the classpath. |
| `grpc-connect` | | Kafka Connect base classes for sources that emit protobuf change bytes. Test fixtures carry `SourceTaskContext` fakes. |
| `grpc-server-support` | | Server-side gRPC pieces every connector process installs: `FlowControlInterceptor` makes each server-streaming send wait until the client is ready, and fails it with `CANCELLED` once the call is cancelled. `WriteStream` runs the frames of one `ConnectorService.Write` call (uploads, dependencies, concurrency) over a connector's `WriteTarget`; `WriteDedupe` keeps idempotency keys in memory. `WatchStream` runs one `ConnectorService.WatchChanges` call (open, acks, sequences, when passes run) over a connector's `WatchSource` (its passes and the upstream events between them). |

## Extension points

All of them are `java.util.ServiceLoader` registrations under
`META-INF/services/`, implemented in the connector repos:

| Interface | Module | What a connector registers |
|---|---|---|
| `ai.pipestream.okf.OkfCatalogSource` | `grpc-okf` | How its crawl maps to an OKF catalog. |
| `ai.pipestream.output.OutputFormat` | `grpc-output-spi` | Extra output formats (for example `microsoft-connector`). |
| `ai.pipestream.output.OutputStore` | `grpc-output-spi` | Extra stores (filesystem and S3 ship here). |
| `ai.pipestream.mcp.McpToolProvider` | `grpc-mcp` | Its MCP tools, built over a channel the server dials to the provider's target. |
| `org.apache.kafka.connect.source.SourceConnector` | `grpc-connect` | Its connector, a subclass of `ChangeSourceConnector` whose task extends `ChangeSourceTask`. This is Kafka Connect's own plugin discovery. |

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
its declared type), `actor` (the mapping's actor), `now` (when the delivery
was kept) and `entry` (the entry built so far), the `cel.bind` macro, the
CEL strings extension (`trim()`, `join()`, `replace()`, ...), the CEL lists
extension (`flatten()`, `distinct()`, ...), and
the functions `okf.segment(string)` (a safe path segment),
`okf.sha256Hex(bytes)`, `okf.titleCase(string)` (`list_item` becomes
`List Item`), `okf.enumName(message, field)`, `okf.iso(timestamp)` and
`okf.double(double)`. `ai.pipestream.okf.OkfRuleFiles` loads and compiles
the files, so a connector build can check its rules the same way the sink
does.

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

## Output

Each connector's completed `Sync` can write crawl artifacts through the
output SPI. `OutputStore` implementations are ServiceLoader jars:
filesystem is the default; `grpc-output-s3` is optional
(`OutputStores.load().has("s3")` is true only when the S3 jar is on the
classpath).

```
OUTPUT_DIR=/data/okf/run
# OUTPUT_STORE=filesystem             # default; set s3 when grpc-output-s3 is loaded
# OUTPUT_FORMATS=okf                  # also: protobuf,json, plus source formats
# OUTPUT_PREFIX=run-2026-08-23
# OUTPUT_S3_BUCKET=knowledge
# OUTPUT_S3_PREFIX=confluence
# OUTPUT_S3_REGION=us-east-1
```

OKF trees land under `{prefix}/okf/` with `bundle.zip` and
`bundle.warc.gz` beside them. WARC is a per-URI archive (ISO 28500): one
`resource` record per live `web_url` whose bytes were captured, a
`conversion` record for the OKF markdown, and an HTML collection page whose
links are those same URIs. An entity a source read only the metadata of (a
`CatalogEntry.notFetched` entry, for example an attachment whose binary was
not downloaded) has its markdown and its link and no `resource` record: a
resource body is never made up for bytes that were not read.
The zip is **not** stored inside the WARC. Protobuf is the same binary
Kafka Connect publishes; JSON is a file export, not the gRPC wire.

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
./gradlew :grpc-integration-host:run
```

The catalog seals the secrets of connections and sink bindings with
`INTEGRATION_SECRET_KEY` (AES-256-GCM); it never returns them. The process
does not start without the key, or with a port that is not a whole number
from 0 to 65535.

## Sync table and connections

A source-agnostic gRPC ledger of where each asset lives, its phase
(initial crawl / update / delete), sync status, and whether it is an
attachment. Connector `Sync` streams write it; MCP and any other client
can query it.

```
SYNC_TABLE_GRPC_PORT=9097
SYNC_TABLE_JDBC_URL=jdbc:sqlite:/data/sync-table.db   # or SYNC_TABLE_DB=/data/sync-table.db
./gradlew :grpc-sync-service:run
```

RPCs: `UpsertAsset`, `GetAsset`, `ListAssets` (stream), `Watch` (stream),
`DeleteAsset`, `Reconcile`, `ReconcileScope`, `GetCheckpoint`,
`PutCheckpoint`.
`ConnectionService` on the same port is the connection catalog (create,
get, list, update, delete, record-probe, plus process settings).
Connectors, MCP, and a future UI call the generated stub; they never open
the SQLite file.

`asset_id` is `{source}:{connection_id}:{kind}:{native_id}`. After a full
crawl a connector calls `Reconcile` with that run's id so rows not seen
this pass become `DELETED`. A connector can stamp `Asset.scope` (the part
of the connection a row was read under, such as a drive id) and call
`ReconcileScope` when a run read only that part in full: rows of another
scope, and rows without one, are left as they are. Every asset,
reconcile and checkpoint call names its `connection_id`. Attachments set `attachment=true` and
`parent_asset_id`. The store is in-memory unless `SYNC_TABLE_JDBC_URL` or
`SYNC_TABLE_DB` points at SQLite. Handlers run on virtual threads.

`Connection` carries a `ConnectionKind` enum (`CONFLUENCE`, `MICROSOFT`)
and per-source credential fields. The `ai.pipestream.integration.v1`
catalog replaces `ConnectionService` with one connector-neutral row.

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

Do not call unbounded `Watch` from a tool; use `ListAssets`. Secrets are
write-only. Get, list, and MCP rows return `hasToken`, never the token.

## Kafka Connect

`grpc-connect` is a library, not a plugin. A connector repo extends
`ChangeSourceConnector` (shared `topic`, `grpc.target`, `grpc.plaintext`
keys; one task) and `ChangeSourceTask` (one `Sync` pass or one crawler
pass per poll, protobuf bytes as values, the resume cursor as the Connect
offset), registers the connector in
`META-INF/services/org.apache.kafka.connect.source.SourceConnector`, and
builds its own plugin zip with this jar inside.

## Proto lint (Buf)

`grpc-sync-api` and `grpc-integration-api` lint with Buf **STANDARD** plus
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
docker build -t grpc-sync -f Dockerfile.sync .
docker build -t grpc-mcp -f Dockerfile.mcp .
```

The MCP image puts `/opt/mcp/lib/*` and `/opt/mcp/ext/*` on the
classpath. Add connector tool jars to `/opt/mcp/ext` in a derived image
or a mount.
