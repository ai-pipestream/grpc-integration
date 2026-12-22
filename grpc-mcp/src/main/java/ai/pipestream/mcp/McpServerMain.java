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
 * <p>{@link McpHttpSettings} names the variables of the endpoint.
 * {@code INTEGRATION_GRPC_TARGET} default {@code localhost:9098}; each
 * provider names its own target variable. The channels are built by the
 * process's {@link GrpcTransport}: they send its call token, and a service's
 * answer over {@value GrpcTransport#ENV_MAX_MESSAGE_BYTES} fails the tool
 * call. Unless {@value GrpcTransport#ENV_SECURITY} is {@code plaintext}, the
 * endpoint is HTTPS with the transport's certificate, and the process does
 * not start without that certificate and
 * {@value McpHttpSettings#ENV_AUTH_TOKENS}.</p>
 */
public final class McpServerMain {

    private static final System.Logger LOG = System.getLogger(McpServerMain.class.getName());

    private McpServerMain() {
    }

    /**
     * Dials the core and every provider target, starts streamable HTTP MCP
     * and blocks until the process is killed.
     *
     * @param args unused
     * @throws IllegalArgumentException when a variable holds a value the process cannot use
     * @throws Exception if the HTTP server fails to start
     */
    public static void main(String[] args) throws Exception {
        GrpcTransport transport = GrpcTransport.from(System.getenv());
        McpHttpSettings settings = McpHttpSettings.from(System.getenv(), transport);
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

        McpHttpServer server = McpHttpServer.start(settings, "pipestream-connectors", tools);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            channels.forEach(GrpcTargets::shutdown);
        }, "mcp-shutdown"));
        LOG.log(System.Logger.Level.INFO, "mcp streamable-http on {0}://{1}:{2}{3} ({4}, calls {5})",
                settings.scheme(), settings.host(), Integer.toString(server.port()), McpHttpServer.ENDPOINT,
                settings.tokens(), transport);
        new CountDownLatch(1).await();
    }
}
