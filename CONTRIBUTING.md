# Contributing

This is the shared core of the ai.pipestream gRPC connectors. Patches
should look like they belong in an Apache-style Java project: typed wire,
comments that pass lint, tests that do not need the internet.

## Before you send a PR

```
./gradlew build          # unit tests + javadoc (-Xdoclint:all -Xwerror)
buf lint                 # STANDARD + COMMENTS on every module in buf.yaml
scripts/stores-test.sh   # after a change to a sink or an output store; needs Docker
```

`buf` is not a Gradle plugin here (codegen stays protoc). Install from
https://buf.build or use the version CI pins (`1.54.0`).

A change here can break the connector repos. Before merging an API
change, build `grpc-confluence` and `grpc-microsoft` against your
checkout: put them next to this directory (or pass
`-PintegrationDir=...`) and run `./gradlew build` there. Their
`settings.gradle.kts` includes this build, so no snapshot publish is
needed.

## Rules that already bit us

- **Source-neutral.** No module here depends on a source API or imports a
  source proto. Connectors serve `ConnectorService` over gRPC; their OKF
  mappings are CEL rule files and their MCP tools register through the
  `McpToolProvider` ServiceLoader entry.
- **No JSON bridge** on the typed gRPC path. Domain messages stay
  protobuf. `McpJson` is for the MCP edge only.
- **Do not invent shared modules.** The catalog and ledger live behind
  `CatalogService` / `LedgerService` gRPC; callers do not open the store.
  Destinations are sinks behind `SinkService`; do not fold a store into a
  connector.
- **No backward compatibility.** Nothing has been released. Change or
  remove fields, rpcs and settings outright: no deprecated fields,
  reserved numbers, aliases, fallbacks or legacy modes.
- **Secrets stay out of git, logs, and PR text.**
- **Buf COMMENTS is strict.** Every service, rpc, message, field, oneof,
  enum, and enum value needs a non-empty comment.
- **Javadoc is strict** on handwritten public/protected API. Generated
  protobuf is excluded.
- **Virtual threads.** gRPC handlers and MCP tool calls are blocking by
  design; the servers run them on virtual threads. Do not introduce a
  platform-thread pool for I/O.

## Layout

See [docs/architecture.md](docs/architecture.md). `*-api` is proto,
`*-service` is a process.
