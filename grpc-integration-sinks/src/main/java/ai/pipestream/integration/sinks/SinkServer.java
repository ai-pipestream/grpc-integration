package ai.pipestream.integration.sinks;

import ai.pipestream.server.FlowControlInterceptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Serves one sink, chosen by {@value #ENV_SINK_ID} ({@code filesystem},
 * {@code s3}, {@code kafka} or {@code okf}), on {@value #ENV_GRPC_PORT}
 * (default {@value #DEFAULT_GRPC_PORT}). The OKF sink keeps its changes in
 * the SQLite database {@value #ENV_STATE_JDBC_URL} names, or in memory when
 * it is unset, and finds the connectors' {@code OkfEntityMapper}s on its
 * classpath and in the jars of {@value #ENV_PLUGIN_DIR}. The core reaches
 * the sink once it is registered with
 * {@code CatalogService.RegisterSink}.
 */
public final class SinkServer implements AutoCloseable {

    /** The sink this process serves. */
    public static final String ENV_SINK_ID = "SINK_ID";
    /** The OKF sink's {@code jdbc:sqlite:} URL; unset = in memory. */
    public static final String ENV_STATE_JDBC_URL = "SINK_STATE_JDBC_URL";
    /** A directory of jars the OKF sink loads connector mappers from; unset = the classpath only. */
    public static final String ENV_PLUGIN_DIR = "SINK_PLUGIN_DIR";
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
        DeliverySink sink = sink(env.getOrDefault(ENV_SINK_ID, "").strip(), env);
        ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
        HealthStatusManager health = new HealthStatusManager();
        Server server = NettyServerBuilder.forPort(port(env.get(ENV_GRPC_PORT))).executor(calls)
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

    private static DeliverySink sink(String sinkId, Map<String, String> env) {
        return switch (sinkId) {
            case FilesystemTargets.SINK_ID -> new OutputSink(new FilesystemTargets());
            case S3Targets.SINK_ID -> new OutputSink(new S3Targets());
            case KafkaSink.SINK_ID -> new KafkaSink();
            case OkfSink.SINK_ID -> OkfSink.start(okfChanges(env.getOrDefault(ENV_STATE_JDBC_URL, "").strip()),
                    plugins(env.getOrDefault(ENV_PLUGIN_DIR, "").strip()));
            default -> throw new IllegalArgumentException(ENV_SINK_ID + " must be filesystem, s3, kafka or okf, not \""
                    + sinkId + "\"");
        };
    }

    private static ClassLoader plugins(String directory) {
        ClassLoader own = SinkServer.class.getClassLoader();
        if (directory.isEmpty()) {
            return own;
        }
        List<URL> jars = new ArrayList<>();
        try (DirectoryStream<Path> found = Files.newDirectoryStream(Path.of(directory), "*.jar")) {
            for (Path jar : found) {
                jars.add(jar.toUri().toURL());
            }
        } catch (IOException | InvalidPathException e) {
            throw new IllegalArgumentException(ENV_PLUGIN_DIR + " cannot be read: " + e.getMessage(), e);
        }
        jars.sort(Comparator.comparing(URL::toString));
        return new URLClassLoader("sink-plugins", jars.toArray(URL[]::new), own);
    }

    private static OkfChanges okfChanges(String jdbcUrl) {
        if (jdbcUrl.isEmpty()) {
            return new MemoryOkfChanges();
        }
        try {
            return SqliteOkfChanges.open(jdbcUrl);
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
