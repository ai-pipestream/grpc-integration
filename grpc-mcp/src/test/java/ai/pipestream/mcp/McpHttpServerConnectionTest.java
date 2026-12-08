package ai.pipestream.mcp;

import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.modelcontextprotocol.client.McpClient;
import io.modelcontextprotocol.client.McpSyncClient;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.server.McpServerFeatures;
import io.modelcontextprotocol.spec.McpSchema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * Connections that end while the server writes to them, and connections that
 * carry many requests. The deadlock these tests guard against: an event loop
 * that waits for an SSE transport's lock while the thread holding that lock
 * waits for the same event loop to write.
 */
class McpHttpServerConnectionTest {

    private static final Duration RESPONSIVE = Duration.ofSeconds(5);
    /** Longer than {@code McpHttpServer.close()}'s own bound, so a hang shows as a failure. */
    private static final Duration CLOSES = Duration.ofSeconds(25);

    private final ExecutorService background = Executors.newVirtualThreadPerTaskExecutor();
    private final List<McpSyncClient> clients = new ArrayList<>();
    private McpHttpServer server;

    @AfterEach
    void stop() {
        clients.forEach(client -> {
            try {
                client.closeGracefully();
            } catch (RuntimeException ignored) {
                // the server side may already be gone
            }
        });
        background.shutdownNow();
        if (server != null) {
            server.close();
        }
    }

    private McpSyncClient client() {
        HttpClientStreamableHttpTransport transport = HttpClientStreamableHttpTransport
                .builder("http://127.0.0.1:" + server.port())
                .endpoint(McpHttpServer.ENDPOINT)
                .build();
        McpSyncClient client = McpClient.sync(transport).requestTimeout(Duration.ofSeconds(10)).build();
        clients.add(client);
        client.initialize();
        return client;
    }

    private static McpServerFeatures.SyncToolSpecification tool(String name,
            Supplier<String> answer) {
        return McpServerFeatures.SyncToolSpecification.builder()
                .tool(McpSchema.Tool.builder(name, Map.of("type", "object")).description(name).build())
                .callHandler((exchange, request) -> McpSchema.CallToolResult.builder()
                        .content(List.of(McpSchema.TextContent.builder(answer.get()).build()))
                        .build())
                .build();
    }

    private static void hold(Channel connection, CountDownLatch gate) {
        connection.eventLoop().execute(() -> {
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    /**
     * Holds the event loop of every open connection until {@code gate} opens,
     * with the connection's close queued behind it, so the loop closes the
     * connection (and runs its close listeners) before any write queued later.
     */
    private List<Channel> holdThenClose(CountDownLatch gate) {
        List<Channel> held = server.openConnections();
        assertThat(held).isNotEmpty();
        for (Channel connection : held) {
            hold(connection, gate);
            connection.close();
        }
        return held;
    }

    /**
     * Closes every open connection on its event loop and holds the loop until
     * {@code gate} opens. Netty runs channelInactive as a task the close
     * queues, so a write queued while the loop is held runs after it.
     */
    private List<Channel> closeThenHold(CountDownLatch gate) {
        List<Channel> held = server.openConnections();
        assertThat(held).isNotEmpty();
        for (Channel connection : held) {
            // One task: the close queues channelInactive behind it, and the task
            // then waits, so nothing else runs on the loop until the gate opens.
            connection.eventLoop().execute(() -> {
                connection.close();
                try {
                    gate.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
        return held;
    }

    private void assertStillServing(List<Channel> held) {
        assertTimeoutPreemptively(RESPONSIVE, () -> {
            for (Channel connection : held) {
                connection.eventLoop().submit(() -> { }).get();
            }
        }, "an event loop of a dropped connection stopped running tasks");
        assertTimeoutPreemptively(Duration.ofSeconds(15), () -> {
            assertThat(client().listTools().tools()).isNotEmpty();
        }, "a new client on a new connection was not served");
        McpHttpServer closing = server;
        server = null;
        assertTimeoutPreemptively(CLOSES, closing::close, "close() did not return");
        assertThat(closing.terminated()).isTrue();
    }

    @Test
    void aClientDroppedWhileItsToolAnswersLeavesTheServerServing() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        server = McpHttpServer.start(0, "test-mcp", List.of(tool("slow", () -> {
            entered.countDown();
            try {
                proceed.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return "done";
        })));
        McpSyncClient dropped = client();
        background.submit(() -> dropped.callTool(McpSchema.CallToolRequest.builder("slow").build()));
        assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();

        // The connection closes on its event loop before the answer's write runs there.
        CountDownLatch gate = new CountDownLatch(1);
        List<Channel> held = holdThenClose(gate);
        proceed.countDown();
        Thread.sleep(500);
        gate.countDown();

        assertStillServing(held);
    }

    @Test
    void aListeningClientDroppedWhileANotificationIsWrittenLeavesTheServerServing() throws Exception {
        server = McpHttpServer.start(0, "test-mcp", List.of(tool("ping", () -> "pong")));
        client();
        assertTimeoutPreemptively(Duration.ofSeconds(10), () -> {
            while (server.openConnections().stream().noneMatch(connection ->
                    connection.attr(NettyStreamableServerTransportProvider.LISTENING_CLOSE).get() != null)) {
                Thread.sleep(50);
            }
        }, "the client opened no listening stream");

        // The listening connection's channelInactive runs on its event loop before
        // the notification's write runs there.
        CountDownLatch gate = new CountDownLatch(1);
        List<Channel> held = closeThenHold(gate);
        McpHttpServer notifying = server;
        background.submit(() -> notifying.mcpServer().notifyToolsListChanged());
        Thread.sleep(500);
        gate.countDown();

        assertStillServing(held);
    }

    @Test
    void aKeepAliveConnectionHoldsNoCloseListenerPerRequest() throws Exception {
        server = McpHttpServer.start(0, "test-mcp", List.of(tool("ping", () -> "pong")));
        McpSyncClient client = client();
        client.callTool(McpSchema.CallToolRequest.builder("ping").build());
        Map<Channel, Integer> before = new HashMap<>();
        for (Channel connection : server.openConnections()) {
            before.put(connection, closeListeners(connection));
        }

        for (int i = 0; i < 25; i++) {
            client.callTool(McpSchema.CallToolRequest.builder("ping").build());
        }

        for (Channel connection : server.openConnections()) {
            assertThat(closeListeners(connection))
                    .as("close listeners on %s after 25 more requests", connection)
                    .isEqualTo(before.getOrDefault(connection, closeListeners(connection)));
            assertThat(closeListeners(connection)).isLessThanOrEqualTo(1);
        }
    }

    /** Listeners registered on the connection's close future (Netty keeps one, or a list). */
    private static int closeListeners(Channel connection) throws ReflectiveOperationException {
        Object promise = connection.closeFuture();
        Class<?> type = promise.getClass();
        while (!type.getSimpleName().equals("DefaultPromise")) {
            type = type.getSuperclass();
        }
        Field single = type.getDeclaredField("listener");
        Field many = type.getDeclaredField("listeners");
        single.setAccessible(true);
        many.setAccessible(true);
        if (single.get(promise) != null) {
            return 1;
        }
        Object list = many.get(promise);
        if (list == null) {
            return 0;
        }
        var size = list.getClass().getDeclaredMethod("size");
        size.setAccessible(true);
        return (int) size.invoke(list);
    }
}
