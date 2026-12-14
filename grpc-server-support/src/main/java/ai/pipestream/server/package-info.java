/**
 * Server-side gRPC pieces every connector process installs:
 * {@link ai.pipestream.server.FlowControlInterceptor} paces server-streaming
 * rpcs to the client.
 */
package ai.pipestream.server;
