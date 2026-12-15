/**
 * Server-side gRPC pieces every connector process installs:
 * {@link ai.pipestream.server.FlowControlInterceptor} paces server-streaming
 * rpcs to the client, and {@link ai.pipestream.server.WriteStream} runs the
 * writes of one {@code ConnectorService.Write} call against a connector's
 * {@link ai.pipestream.server.WriteTarget}, with
 * {@link ai.pipestream.server.WriteDedupe} keeping answers by idempotency key.
 */
package ai.pipestream.server;
