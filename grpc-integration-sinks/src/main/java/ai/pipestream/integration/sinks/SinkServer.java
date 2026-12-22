package ai.pipestream.integration.sinks;

import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.SecretSeal;
import ai.pipestream.okf.OkfRuleFiles;
import ai.pipestream.okf.OkfRules;
import ai.pipestream.server.FlowControlInterceptor;
import ai.pipestream.server.GrpcTransport;
import io.grpc.Server;
import io.grpc.ServerBuilder;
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
 * (default {@value #DEFAULT_GRPC_PORT}). The OKF sink maps entities with the
 * connectors' OKF rule files in {@value #ENV_PLUGIN_DIR} and keeps what it
 * has accepted in the SQLite database {@value #ENV_STATE_JDBC_URL} names,
 * its bindings' secrets sealed with {@value #ENV_SECRET_KEY}; it does not
 * start without the three. Up to {@value #ENV_OKF_WRITERS} bundles (default
 * {@value #DEFAULT_OKF_WRITERS}) are written at once. Rules that read
 * content read it from the core at {@value #ENV_INTEGRATION_TARGET} (default
 * {@value #DEFAULT_INTEGRATION_TARGET}). The server and that channel are
 * built by the {@link GrpcTransport} of the environment: the server
 * authenticates the core, and does not start under TLS without a
 * certificate and a way to do that. A delivery, or a frame of content, over
 * {@value GrpcTransport#ENV_MAX_MESSAGE_BYTES} is refused. The core reaches
 * the sink once it is registered with {@code CatalogService.RegisterSink}.
 */
public final class SinkServer implements AutoCloseable {

    /** The sink this process serves. */
    public static final String ENV_SINK_ID = "SINK_ID";
    /** The {@code jdbc:sqlite:} URL of the database file the OKF sink requires. */
    public static final String ENV_STATE_JDBC_URL = "SINK_STATE_JDBC_URL";
    /** The base64 AES-256 key the OKF sink requires; it seals the bindings' secrets in its database. */
    public static final String ENV_SECRET_KEY = "SINK_SECRET_KEY";
    /** How many bundles the OKF sink writes at once. */
    public static final String ENV_OKF_WRITERS = "SINK_OKF_WRITERS";
    /** The bundles written at once when {@value #ENV_OKF_WRITERS} is unset. */
    public static final int DEFAULT_OKF_WRITERS = 4;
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
     * @throws IOException when the port cannot be bound or the OKF sink's database cannot be read
     * @throws IllegalArgumentException when a variable holds a value the process cannot use
     */
    public static SinkServer start(Map<String, String> env) throws IOException {
        GrpcTransport transport = GrpcTransport.from(env);
        ServerBuilder<?> builder = transport.server(port(env.get(ENV_GRPC_PORT)));
        DeliverySink sink = sink(env.getOrDefault(ENV_SINK_ID, "").strip(), env, transport);
        ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
        HealthStatusManager health = new HealthStatusManager();
        Server server = builder.executor(calls)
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
        LOG.log(System.Logger.Level.INFO, "{0} sink listening on port {1} ({2})", sink.descriptor().getSinkId(),
                Integer.toString(server.getPort()), transport);
        return new SinkServer(sink, server, calls);
    }

    private static DeliverySink sink(String sinkId, Map<String, String> env, GrpcTransport transport)
            throws IOException {
        return switch (sinkId) {
            case FilesystemTargets.SINK_ID -> new OutputSink(new FilesystemTargets());
            case S3Targets.SINK_ID -> new OutputSink(new S3Targets());
            case KafkaSink.SINK_ID -> new KafkaSink();
            case OkfSink.SINK_ID -> {
                List<OkfRules> rules = okfRules(env.getOrDefault(ENV_PLUGIN_DIR, "").strip());
                int writers = okfWriters(env.get(ENV_OKF_WRITERS));
                OkfState state = okfState(env.getOrDefault(ENV_STATE_JDBC_URL, "").strip(),
                        env.getOrDefault(ENV_SECRET_KEY, "").strip());
                try {
                    yield OkfSink.start(state, rules, content(rules, env, transport), writers);
                } catch (IOException | RuntimeException e) {
                    state.close();
                    throw e;
                }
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

    private static OkfState okfState(String jdbcUrl, String secretKey) {
        if (jdbcUrl.isEmpty()) {
            throw new IllegalArgumentException(ENV_STATE_JDBC_URL + " is required for the okf sink: the jdbc:sqlite:"
                    + " URL of the file it keeps accepted deliveries in");
        }
        if (secretKey.isEmpty()) {
            throw new IllegalArgumentException(ENV_SECRET_KEY + " is required for the okf sink: 32 random bytes,"
                    + " base64-encoded; it seals the bindings' secrets with it");
        }
        SecretSeal seal;
        try {
            seal = AesGcmSeal.fromBase64(secretKey);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(ENV_SECRET_KEY + " is not 32 bytes, base64-encoded", e);
        }
        try {
            return OkfState.open(jdbcUrl, seal);
        } catch (SQLException | IllegalArgumentException e) {
            throw new IllegalArgumentException(ENV_STATE_JDBC_URL + " cannot be used: " + e.getMessage(), e);
        } catch (IllegalStateException e) {
            throw new IllegalArgumentException(ENV_SECRET_KEY + " does not open the secrets in the OKF sink's"
                    + " database: " + e.getMessage(), e);
        }
    }

    private static int okfWriters(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_OKF_WRITERS;
        }
        int writers = wholeNumber(ENV_OKF_WRITERS, value);
        if (writers < 1) {
            throw new IllegalArgumentException(ENV_OKF_WRITERS + " must be 1 or more");
        }
        return writers;
    }

    private static int wholeNumber(String name, String value) {
        try {
            return Integer.parseInt(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number, not \"" + value + "\"", e);
        }
    }

    private static int port(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_GRPC_PORT;
        }
        int port = wholeNumber(ENV_GRPC_PORT, value);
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
        server.awaitTermination();
    }
}
