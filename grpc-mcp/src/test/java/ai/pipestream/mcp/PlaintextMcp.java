package ai.pipestream.mcp;

import ai.pipestream.server.GrpcTransport;
import io.modelcontextprotocol.server.McpServerFeatures;

import java.util.List;
import java.util.Map;

/** Starts MCP servers over plain HTTP that ask for no token, for tests of what the endpoint serves. */
final class PlaintextMcp {

    private PlaintextMcp() {
    }

    static McpHttpServer start(String name, List<McpServerFeatures.SyncToolSpecification> tools) throws Exception {
        Map<String, String> env = Map.of(GrpcTransport.ENV_SECURITY, "plaintext", McpHttpSettings.ENV_PORT, "0");
        return McpHttpServer.start(McpHttpSettings.from(env, GrpcTransport.from(env)), name, tools);
    }
}
