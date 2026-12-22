package ai.pipestream.integration.sinks;

import ai.pipestream.okf.OkfRuleFiles;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.server.FlowControlInterceptor;
import ai.pipestream.server.GrpcTransport;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import java.io.IOException;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Serves one sink, chosen by {@value #ENV_SINK_ID} ({@code filesystem},
 * {@code s3}, {@code kafka} or {@code okf}), on {@value #ENV_GRPC_PORT}
 * (default {@value #DEFAULT_GRPC_PORT}). The OKF sink keeps its entries in
 * the SQLite database {@value #ENV_STATE_JDBC_URL} names, or in memory when
 * it is unset, and maps entities with the connectors' OKF rule files in
 * {@value #ENV_PLUGIN_DIR}; rules that read content read it from the core
 * at {@value #ENV_INTEGRATION_TARGET} (default
 * {@value #DEFAULT_INTEGRATION_TARGET}). A delivery, or a frame of content,
 * over {@value GrpcTransport#ENV_MAX_MESSAGE_BYTES} is refused. The core
 * reaches the sink once it is registered with
 * {@code CatalogService.RegisterSink}.
 */
public final class SinkServer implements AutoCloseable {

    /** The sink this process serves. */
    public static final String ENV_SINK_ID = "SINK_ID";
    /** The OKF sink's {@code jdbc:sqlite:} URL; unset = in memory. */
    public static final String ENV_STATE_JDBC_URL = "SINK_STATE_JDBC_URL";
    /** The directory of connector OKF rule files the OKF sink requires. */
    public static final String ENV_PLUGIN_DIR = "SINK_PLUGIN_DIR";
    /** The core's gRPC {@code host:port}, for OKF rules that read content. */
    public static final String ENV_INTEGRATION_TARGET = "INTEGRATION_GRPC_TARGET";
    /** The core target when {@value #ENV_INTEGRATION_TARGET} is unset. */
    public static final String DEFAULT_INTEGRATION_TARGET = "localhost:9098";
    /** The gRPC listen port. */
    public static final String ENV_GRPC_PORT = "SINK_GRPC_PORT";
    /** The port when {@value #ENV_GRPC_PORT} is unset. */
    public static final int DEFAULT_GRPC_PORT = 9099;

    private static final System.Logger LOG = System.getLogger(SinkServer.class.getName());

    private final DeliverySink sink;
    private final Server server;
    private final ExecutorService calls;

    private SinkServer(DeliverySink sink, Server server, ExecutorService calls) {
        this.sink = sink;
        this.server = server;
        this.calls = calls;
    }

    /**
     * Starts the sink named by {@code env}.
     *
     * @param env the environment
     * @return the running server
     * @throws IOException when the port cannot be bound
     * @throws IllegalArgumentException when a variable holds a value the process cannot use
     */
    public static SinkServer start(Map<String, String> env) throws IOException {
        GrpcTransport transport = GrpcTransport.from(env);
        DeliverySink sink = sink(env.getOrDefault(ENV_SINK_ID, "").strip(), env, transport);
        ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
        HealthStatusManager health = new HealthStatusManager();
        Server server = transport.server(port(env.get(ENV_GRPC_PORT))).executor(calls)
                .addService(ServerInterceptors.intercept(new SinkGrpcService(sink), new FlowControlInterceptor()))
                .addService(health.getHealthService())
                .addService(ProtoReflectionServiceV1.newInstance())
                .build();
        try {
            server.start();
        } catch (IOException e) {
            sink.close();
            calls.shutdownNow();
            throw e;
        }
        health.setStatus("", HealthCheckResponse.ServingStatus.SERVING);
        return new SinkServer(sink, server, calls);
    }

    private static DeliverySink sink(String sinkId, Map<String, String> env, GrpcTransport transport) {
        return switch (sinkId) {
            case FilesystemTargets.SINK_ID -> new OutputSink(new FilesystemTargets());
            case S3Targets.SINK_ID -> new OutputSink(new S3Targets());
            case KafkaSink.SINK_ID -> new KafkaSink();
            case OkfSink.SINK_ID -> {
                List<OkfRules> rules = okfRules(env.getOrDefault(ENV_PLUGIN_DIR, "").strip());
                yield OkfSink.start(okfEntries(env.getOrDefault(ENV_STATE_JDBC_URL, "").strip()), rules,
                        content(rules, env, transport));
            }
            default -> throw new IllegalArgumentException(ENV_SINK_ID + " must be filesystem, s3, kafka or okf, not \""
                    + sinkId + "\"");
        };
    }

    private static List<OkfRules> okfRules(String directory) {
        if (directory.isEmpty()) {
            throw new IllegalArgumentException(ENV_PLUGIN_DIR + " is required for the okf sink");
        }
        List<OkfRules> rules;
        try {
            rules = OkfRuleFiles.load(Path.of(directory));
        } catch (IOException | InvalidPathException e) {
            throw new IllegalArgumentException(ENV_PLUGIN_DIR + " cannot be read: " + e.getMessage(), e);
        }
        if (rules.isEmpty()) {
            throw new IllegalArgumentException(ENV_PLUGIN_DIR + " holds no *" + OkfRuleFiles.MAPPING_SUFFIX + " file");
        }
        return rules;
    }

    /** Reads content from the core when any rules read it. */
    private static EntityContent content(List<OkfRules> rules, Map<String, String> env, GrpcTransport transport) {
        boolean reads = rules.stream().anyMatch(connector -> connector.kinds().stream()
                .anyMatch(connector::readsContent));
        if (!reads) {
            return EntityContent.NONE;
        }
        String target = env.getOrDefault(ENV_INTEGRATION_TARGET, "").strip();
        return EntityContent.through(transport.channel(target.isEmpty() ? DEFAULT_INTEGRATION_TARGET : target)
                .build());
    }

    private static OkfEntryStore okfEntries(String jdbcUrl) {
        if (jdbcUrl.isEmpty()) {
            return new MemoryOkfEntryStore();
        }
        try {
            return SqliteOkfEntryStore.open(jdbcUrl);
        } catch (SQLException e) {
            throw new IllegalArgumentException(ENV_STATE_JDBC_URL + " cannot be opened: " + e.getMessage(), e);
        }
    }

    private static int port(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_GRPC_PORT;
        }
        int port;
        try {
            port = Integer.parseInt(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_GRPC_PORT + " must be a whole number, not \"" + value + "\"", e);
        }
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException(ENV_GRPC_PORT + " must be a port number from 0 to 65535");
        }
        return port;
    }

    /**
     * The port the server listens on.
     *
     * @return the port
     */
    public int port() {
        return server.getPort();
    }

    /**
     * The id of the sink served.
     *
     * @return the sink id
     */
    public String sinkId() {
        return sink.descriptor().getSinkId();
    }

    /**
     * Blocks until the server stops.
     *
     * @throws InterruptedException when the wait is interrupted
     */
    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    /** Stops serving and closes what the sink holds open. */
    @Override
    public void close() {
        server.shutdown();
        try {
            if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
        sink.close();
        calls.shutdownNow();
    }

    /**
     * Starts the sink from the process environment and serves until the process is stopped.
     *
     * @param args unused
     * @throws Exception when the server cannot start or the wait is interrupted
     */
    public static void main(String[] args) throws Exception {
        SinkServer server = start(System.getenv());
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "sink-shutdown"));
        LOG.log(System.Logger.Level.INFO, "{0} sink listening on port {1}", server.sinkId(), server.port());
        server.awaitTermination();
    }
}
