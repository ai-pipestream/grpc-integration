/**
 * The gRPC pieces every process shares.
 * {@link ai.pipestream.server.GrpcTransport} builds its servers and channels,
 * encrypted and authenticated as the process is configured, and
 * {@link ai.pipestream.server.BearerTokens} checks the tokens of its callers.
 * The rest is what a connector process installs:
 * {@link ai.pipestream.server.FlowControlInterceptor} paces server-streaming
 * rpcs to the client, {@link ai.pipestream.server.EntitySizeGuard} reports an
 * entity too large for the caller as an entity error, and
 * {@link ai.pipestream.server.WriteStream} runs the
 * writes of one {@code ConnectorService.Write} call against a connector's
 * {@link ai.pipestream.server.WriteTarget}, with
 * {@link ai.pipestream.server.WriteDedupe} keeping answers by idempotency key.
 */
package ai.pipestream.server;
