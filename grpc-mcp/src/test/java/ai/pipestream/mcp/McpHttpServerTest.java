package ai.pipestream.mcp;

import ai.pipestream.integration.host.HostSettings;
import ai.pipestream.integration.host.IntegrationHost;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class McpHttpServerTest {

    @TempDir
    Path dir;

    private IntegrationHost host;
    private ManagedChannel channel;
    private McpHttpServer mcp;

    @AfterEach
    void stop() {
        if (mcp != null) {
            mcp.close();
        }
        if (channel != null) {
            channel.shutdownNow();
        }
        if (host != null) {
            host.close();
        }
    }

    @Test
    void closeFreesThePortAndStopsTheEventLoops() throws Exception {
        McpHttpServer server = PlaintextMcp.start("test-mcp", List.of());
        int port = server.port();

        server.close();

        assertThat(server.terminated()).isTrue();
        try (ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress(McpHttpSettings.DEFAULT_HOST, port));
            assertThat(socket.getLocalPort()).isEqualTo(port);
        }
    }

    @Test
    void streamableHttpListsAndCallsTheContractTools() throws Exception {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        String ledger = "jdbc:sqlite:" + dir.resolve("ledger.db");
        EntityRef ref = EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1").setKind("page")
                .setNativeId("P1").build();
        record(ledger, Asset.newBuilder().setRef(ref).setRevisionId("r1").setFingerprint("f1").setRunId("run-1")
                .setTitle("Notes").build());
        GrpcTransport transport = GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));
        host = IntegrationHost.start(new HostSettings(0, ledger, Ledger.DEFAULT_BATCH_SIZE, "", "",
                HostSettings.DEFAULT_RUN_LOG_FRAMES, HostSettings.DEFAULT_RUN_RETENTION,
                HostSettings.DEFAULT_DELIVERIES_IN_FLIGHT, "",
                Base64.getEncoder().encodeToString(key), transport));
        channel = transport.channel("127.0.0.1:" + host.port()).build();

        mcp = PlaintextMcp.start("test-mcp", ContractTools.of(channel));
        HttpClientStreamableHttpTransport http = HttpClientStreamableHttpTransport
                .builder("http://127.0.0.1:" + mcp.port())
                .endpoint(McpHttpServer.ENDPOINT)
                .build();
        try (McpSyncClient client = McpClient.sync(http)
                .requestTimeout(Duration.ofSeconds(15))
                .build()) {
            client.initialize();
            List<McpSchema.Tool> tools = client.listTools().tools();
            assertThat(tools).extracting(McpSchema.Tool::name)
                    .contains("catalog_create_connection", "entity_start_extract", "entity_watch_run",
                            "entity_list_sink_binding_states", "ledger_get_asset", "ledger_list_assets", "ledger_watch")
                    .doesNotContain("ledger_write_record_asset");
            McpSchema.Tool create = tools.stream().filter(tool -> tool.name().equals("catalog_create_connection"))
                    .findFirst().orElseThrow();
            assertThat(create.description()).isNotBlank();
            assertThat(create.inputSchema()).extractingByKey("properties").asInstanceOf(
                    org.assertj.core.api.InstanceOfAssertFactories.MAP).containsKey("connection");

            McpSchema.CallToolResult row = call(client, "ledger_get_asset", Map.of("ref", Map.of(
                    "connectorId", "fake", "connectionId", "conn-1", "kind", "page", "nativeId", "P1")));
            assertThat(row.isError()).isFalse();
            assertThat(text(row)).contains("\"title\": \"Notes\"", "\"revisionId\": \"r1\"");

            McpSchema.CallToolResult watched = call(client, "ledger_watch", Map.of("afterPosition", 0,
                    "maxFrames", 1));
            assertThat(watched.isError()).isFalse();
            assertThat(text(watched)).contains("\"nativeId\": \"P1\"", "\"complete\":false");

            McpSchema.CallToolResult missing = call(client, "entity_get_run", Map.of("runId", "nope"));
            assertThat(missing.isError()).isTrue();
            assertThat(text(missing)).startsWith("NOT_FOUND");

            McpSchema.CallToolResult unknown = call(client, "ledger_list_assets", Map.of("bogus", 1));
            assertThat(unknown.isError()).isTrue();
            assertThat(text(unknown)).contains("bogus");

            McpSchema.CallToolResult unregistered = call(client, "entity_invoke_entity_action", Map.of(
                    "connectionId", "conn-1", "customActionId", "copy",
                    "request", Map.of("@type", "type.googleapis.com/no.such.Type")));
            assertThat(unregistered.isError()).isTrue();
            assertThat(text(unregistered)).startsWith("the arguments are not a valid ai.pipestream.integration.v1"
                    + ".InvokeEntityActionRequest");
        }
    }

    /** Writes a row to a ledger the core has not opened yet. */
    private static void record(String jdbcUrl, Asset asset) throws Exception {
        String name = InProcessServerBuilder.generateName();
        try (Ledger ledger = Ledger.open(jdbcUrl)) {
            Server writes = InProcessServerBuilder.forName(name).directExecutor()
                    .addService(new LedgerWriteGrpcService(ledger)).build().start();
            ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
            try {
                LedgerWriteServiceGrpc.newBlockingStub(channel).recordAsset(RecordAssetRequest.newBuilder()
                        .setAsset(asset).build());
            } finally {
                channel.shutdownNow();
                writes.shutdownNow();
            }
        }
    }

    private static McpSchema.CallToolResult call(McpSyncClient client, String tool, Map<String, Object> args) {
        return client.callTool(McpSchema.CallToolRequest.builder(tool).arguments(args).build());
    }

    private static String text(McpSchema.CallToolResult result) {
        return ((McpSchema.TextContent) result.content().getFirst()).text();
    }
}
