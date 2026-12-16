package ai.pipestream.mcp;

import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** The {@code app_status} tool: the gRPC targets this MCP process calls. */
public final class AppMcpTools {

    private AppMcpTools() {
    }

    /**
     * The status tool.
     *
     * @param targets {@code host:port} per name (for example {@code integration},
     *        {@code confluence}); {@code app_status} reports each as {@code <name>Target}
     * @return tool specs
     */
    public static List<McpServerFeatures.SyncToolSpecification> of(Map<String, String> targets) {
        Map<String, Object> body = new LinkedHashMap<>();
        targets.forEach((name, target) -> body.put(name + "Target", target));
        String text = McpJson.write(body);
        return List.of(McpServerFeatures.SyncToolSpecification.builder()
                .tool(McpSchema.Tool.builder("app_status", McpJson.objectSchema(Map.of(), List.of()))
                        .description("Show the gRPC targets this MCP process calls").build())
                .callHandler((exchange, request) -> McpSchema.CallToolResult.builder()
                        .content(List.of(McpSchema.TextContent.builder(text).build())).build())
                .build());
    }
}
