package ai.pipestream.mcp;

import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import io.modelcontextprotocol.server.McpServerFeatures;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Combined MCP process. Dials the core process for the catalog, entity
 * and ledger tools ({@link ContractTools}), plus one channel per
 * {@link McpToolProvider} found on the classpath (Confluence, Microsoft,
 * ...), and exposes every tool on one {@code /mcp} endpoint.
 *
 * <p>{@code MCP_PORT} default 8090. {@code INTEGRATION_GRPC_TARGET} default
 * {@code localhost:9098}; each provider names its own target variable. A
 * service's answer over {@value GrpcTransport#ENV_MAX_MESSAGE_BYTES} fails
 * the tool call.</p>
 */
public final class McpServerMain {

    /** Environment variable for the HTTP listen port. */
    public static final String ENV_PORT = "MCP_PORT";
    /** Fallback listen port when {@link #ENV_PORT} is unset or not a number. */
    public static final int DEFAULT_PORT = 8090;

    private static final System.Logger LOG = System.getLogger(McpServerMain.class.getName());

    private McpServerMain() {
    }

    /**
     * Dials the core and every provider target, starts streamable HTTP MCP
     * on {@link #ENV_PORT} (default {@link #DEFAULT_PORT}), and blocks until
     * the process is killed.
     *
     * @param args unused
     * @throws IllegalArgumentException when {@value GrpcTransport#ENV_MAX_MESSAGE_BYTES} holds no usable limit
     * @throws Exception if the HTTP server fails to start
     */
    public static void main(String[] args) throws Exception {
        GrpcTransport transport = GrpcTransport.from(System.getenv());
        List<ManagedChannel> channels = new ArrayList<>();
        List<McpServerFeatures.SyncToolSpecification> tools = new ArrayList<>();
        Map<String, String> targets = new LinkedHashMap<>();
        for (McpToolProvider provider : McpToolProviders.load()) {
            String target = GrpcTargets.target(provider.targetEnvironmentVariable(),
                    provider.defaultTarget());
            ManagedChannel channel = transport.channel(target).build();
            channels.add(channel);
            tools.addAll(provider.tools(channel));
            targets.put(provider.name(), target);
            LOG.log(System.Logger.Level.INFO, "mcp tools from {0} -> {1}", provider.name(), target);
        }
        String coreTarget = GrpcTargets.target(GrpcTargets.ENV_INTEGRATION, GrpcTargets.DEFAULT_INTEGRATION);
        ManagedChannel core = transport.channel(coreTarget).build();
        channels.add(core);
        targets.put("integration", coreTarget);
        tools.addAll(ContractTools.of(core));
        tools.addAll(AppMcpTools.of(targets));

        int port = parseInt(System.getenv(ENV_PORT), DEFAULT_PORT);
        McpHttpServer server = McpHttpServer.start(port, "pipestream-connectors", tools);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            channels.forEach(GrpcTargets::shutdown);
        }, "mcp-shutdown"));
        LOG.log(System.Logger.Level.INFO, "mcp streamable-http on :{0}{1}", server.port(),
                McpHttpServer.ENDPOINT);
        new CountDownLatch(1).await();
    }

    private static int parseInt(String value, int fallback) {
        if (value == null || value.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return fallback;
        }
    }
}
