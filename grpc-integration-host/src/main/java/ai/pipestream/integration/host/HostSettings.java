package ai.pipestream.integration.host;

import ai.pipestream.integration.entity.EntityGrpcService;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.server.GrpcTransport;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * What the core process is started with.
 *
 * @param port the gRPC listen port; {@code 0} picks a free one
 * @param ledgerJdbcUrl the ledger's {@code jdbc:sqlite:} URL, or empty to keep the ledger in memory
 * @param ledgerBatchSize the most rows the ledger reads or changes before it serves the next call that waits
 * @param catalogJdbcUrl the catalog's {@code jdbc:sqlite:} URL, or empty to keep the catalog in memory
 * @param runJdbcUrl the runs' {@code jdbc:sqlite:} URL, or empty to keep the runs and their logs in memory
 * @param runLogFrames the most frames each run's log keeps, the newest; older ones are pruned
 * @param runRetention how long an ended run is kept, and the frames and passes of a run that goes on
 * @param deliveriesInFlight the most deliveries a sink binding has in flight at once
 * @param payloadJdbcUrl the payload store's {@code jdbc:sqlite:} URL, or empty to keep the envelopes in memory
 * @param secretKey the base64 AES-256 key the catalog seals stored secrets with
 * @param transport builds and secures the process's gRPC server and its channels to connectors, hooks and sinks
 */
public record HostSettings(int port, String ledgerJdbcUrl, int ledgerBatchSize, String catalogJdbcUrl,
        String runJdbcUrl, int runLogFrames, Duration runRetention, int deliveriesInFlight, String payloadJdbcUrl,
        String secretKey, GrpcTransport transport) {

    /** Environment variable for the gRPC listen port. */
    public static final String ENV_GRPC_PORT = "INTEGRATION_GRPC_PORT";
    /** Environment variable for the ledger's {@code jdbc:sqlite:} URL. */
    public static final String ENV_LEDGER_JDBC_URL = "INTEGRATION_LEDGER_JDBC_URL";
    /** Environment variable for the most rows the ledger reads or changes at a time. */
    public static final String ENV_LEDGER_BATCH_SIZE = "INTEGRATION_LEDGER_BATCH_SIZE";
    /** Environment variable for the catalog's {@code jdbc:sqlite:} URL. */
    public static final String ENV_CATALOG_JDBC_URL = "INTEGRATION_CATALOG_JDBC_URL";
    /** Environment variable for the runs' {@code jdbc:sqlite:} URL. */
    public static final String ENV_RUN_JDBC_URL = "INTEGRATION_RUN_JDBC_URL";
    /** Environment variable for the newest frames each run's log keeps. */
    public static final String ENV_RUN_LOG_FRAMES = "INTEGRATION_RUN_LOG_FRAMES";
    /** Environment variable for the seconds an ended run is kept, and the frames and passes of a run that goes on. */
    public static final String ENV_RUN_RETENTION_SECONDS = "INTEGRATION_RUN_RETENTION_SECONDS";
    /** Environment variable for the most deliveries a sink binding has in flight at once. */
    public static final String ENV_DELIVERIES_IN_FLIGHT = "INTEGRATION_DELIVERIES_IN_FLIGHT";
    /** Environment variable for the payload store's {@code jdbc:sqlite:} URL. */
    public static final String ENV_PAYLOAD_JDBC_URL = "INTEGRATION_PAYLOAD_JDBC_URL";
    /** Environment variable for the base64 AES-256 key that seals the catalog's secrets. */
    public static final String ENV_SECRET_KEY = "INTEGRATION_SECRET_KEY";
    /** Listen port when {@link #ENV_GRPC_PORT} is unset. */
    public static final int DEFAULT_GRPC_PORT = 9098;
    /** Rows the ledger reads or changes at a time when {@link #ENV_LEDGER_BATCH_SIZE} is unset. */
    public static final int DEFAULT_LEDGER_BATCH_SIZE = Ledger.DEFAULT_BATCH_SIZE;
    /** Frames each run's log keeps when {@link #ENV_RUN_LOG_FRAMES} is unset. */
    public static final int DEFAULT_RUN_LOG_FRAMES = EntityGrpcService.DEFAULT_RUN_LOG_FRAMES;
    /** How long runs are kept when {@link #ENV_RUN_RETENTION_SECONDS} is unset. */
    public static final Duration DEFAULT_RUN_RETENTION = EntityGrpcService.DEFAULT_RUN_RETENTION;
    /** Deliveries a sink binding has in flight at once when {@link #ENV_DELIVERIES_IN_FLIGHT} is unset. */
    public static final int DEFAULT_DELIVERIES_IN_FLIGHT = EntityGrpcService.DEFAULT_DELIVERIES_IN_FLIGHT;

    /**
     * Checks the settings.
     *
     * @throws IllegalArgumentException when the port is out of range, the batch size, the frames kept or the
     *     deliveries in flight are less than 1, the run retention is under a second, or the key is blank
     */
    public HostSettings {
        Objects.requireNonNull(ledgerJdbcUrl, "ledgerJdbcUrl");
        Objects.requireNonNull(catalogJdbcUrl, "catalogJdbcUrl");
        Objects.requireNonNull(runJdbcUrl, "runJdbcUrl");
        Objects.requireNonNull(runRetention, "runRetention");
        Objects.requireNonNull(payloadJdbcUrl, "payloadJdbcUrl");
        Objects.requireNonNull(secretKey, "secretKey");
        Objects.requireNonNull(transport, "transport");
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException(ENV_GRPC_PORT + " must be a port number from 0 to 65535");
        }
        if (ledgerBatchSize < 1) {
            throw new IllegalArgumentException(ENV_LEDGER_BATCH_SIZE + " must be at least 1");
        }
        if (runLogFrames < 1) {
            throw new IllegalArgumentException(ENV_RUN_LOG_FRAMES + " must be at least 1");
        }
        if (runRetention.toSeconds() < 1) {
            throw new IllegalArgumentException(ENV_RUN_RETENTION_SECONDS + " must be at least 1");
        }
        if (deliveriesInFlight < 1) {
            throw new IllegalArgumentException(ENV_DELIVERIES_IN_FLIGHT + " must be at least 1");
        }
        if (secretKey.isBlank()) {
            throw new IllegalArgumentException(ENV_SECRET_KEY
                    + " must be set to 32 random bytes, base64-encoded; the catalog seals stored secrets with it");
        }
    }

    /**
     * Reads the settings from environment variables.
     *
     * @param env the environment
     * @return the settings
     * @throws IllegalArgumentException when a variable holds a value the process cannot use
     */
    public static HostSettings from(Map<String, String> env) {
        return new HostSettings(number(env, ENV_GRPC_PORT, DEFAULT_GRPC_PORT),
                env.getOrDefault(ENV_LEDGER_JDBC_URL, "").strip(),
                number(env, ENV_LEDGER_BATCH_SIZE, DEFAULT_LEDGER_BATCH_SIZE),
                env.getOrDefault(ENV_CATALOG_JDBC_URL, "").strip(), env.getOrDefault(ENV_RUN_JDBC_URL, "").strip(),
                number(env, ENV_RUN_LOG_FRAMES, DEFAULT_RUN_LOG_FRAMES),
                Duration.ofSeconds(number(env, ENV_RUN_RETENTION_SECONDS,
                        Math.toIntExact(DEFAULT_RUN_RETENTION.toSeconds()))),
                number(env, ENV_DELIVERIES_IN_FLIGHT, DEFAULT_DELIVERIES_IN_FLIGHT),
                env.getOrDefault(ENV_PAYLOAD_JDBC_URL, "").strip(), env.getOrDefault(ENV_SECRET_KEY, ""),
                GrpcTransport.from(env));
    }

    private static int number(Map<String, String> env, String name, int unset) {
        String value = env.getOrDefault(name, "");
        if (value.isBlank()) {
            return unset;
        }
        try {
            return Integer.parseInt(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(name + " must be a whole number, not \"" + value + "\"", e);
        }
    }

    /**
     * The settings with every secret left out.
     *
     * @return port, store URLs, batch size, frames kept, run retention, deliveries in flight and transport
     */
    @Override
    public String toString() {
        return "HostSettings[port=" + port + ", ledgerJdbcUrl=" + ledgerJdbcUrl + ", ledgerBatchSize="
                + ledgerBatchSize + ", catalogJdbcUrl=" + catalogJdbcUrl + ", runJdbcUrl=" + runJdbcUrl
                + ", runLogFrames=" + runLogFrames + ", runRetention=" + runRetention + ", deliveriesInFlight="
                + deliveriesInFlight + ", payloadJdbcUrl=" + payloadJdbcUrl + ", transport=" + transport + "]";
    }
}
