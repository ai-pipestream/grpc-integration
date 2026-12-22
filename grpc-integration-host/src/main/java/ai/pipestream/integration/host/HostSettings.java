package ai.pipestream.integration.host;

import ai.pipestream.server.GrpcTransport;
import java.util.Map;
import java.util.Objects;

/**
 * What the core process is started with.
 *
 * @param port the gRPC listen port; {@code 0} picks a free one
 * @param ledgerJdbcUrl the ledger's {@code jdbc:sqlite:} URL, or empty to keep the ledger in memory
 * @param catalogJdbcUrl the catalog's {@code jdbc:sqlite:} URL, or empty to keep the catalog in memory
 * @param runJdbcUrl the runs' {@code jdbc:sqlite:} URL, or empty to keep the runs and their logs in memory
 * @param payloadJdbcUrl the payload store's {@code jdbc:sqlite:} URL, or empty to keep the envelopes in memory
 * @param secretKey the base64 AES-256 key the catalog seals stored secrets with
 * @param transport builds the process's gRPC server and its channels to connectors, hooks and sinks
 */
public record HostSettings(int port, String ledgerJdbcUrl, String catalogJdbcUrl, String runJdbcUrl,
        String payloadJdbcUrl, String secretKey, GrpcTransport transport) {

    /** Environment variable for the gRPC listen port. */
    public static final String ENV_GRPC_PORT = "INTEGRATION_GRPC_PORT";
    /** Environment variable for the ledger's {@code jdbc:sqlite:} URL. */
    public static final String ENV_LEDGER_JDBC_URL = "INTEGRATION_LEDGER_JDBC_URL";
    /** Environment variable for the catalog's {@code jdbc:sqlite:} URL. */
    public static final String ENV_CATALOG_JDBC_URL = "INTEGRATION_CATALOG_JDBC_URL";
    /** Environment variable for the runs' {@code jdbc:sqlite:} URL. */
    public static final String ENV_RUN_JDBC_URL = "INTEGRATION_RUN_JDBC_URL";
    /** Environment variable for the payload store's {@code jdbc:sqlite:} URL. */
    public static final String ENV_PAYLOAD_JDBC_URL = "INTEGRATION_PAYLOAD_JDBC_URL";
    /** Environment variable for the base64 AES-256 key that seals the catalog's secrets. */
    public static final String ENV_SECRET_KEY = "INTEGRATION_SECRET_KEY";
    /** Listen port when {@link #ENV_GRPC_PORT} is unset. */
    public static final int DEFAULT_GRPC_PORT = 9098;

    /**
     * Checks the settings.
     *
     * @throws IllegalArgumentException when the port is out of range or the key is blank
     */
    public HostSettings {
        Objects.requireNonNull(ledgerJdbcUrl, "ledgerJdbcUrl");
        Objects.requireNonNull(catalogJdbcUrl, "catalogJdbcUrl");
        Objects.requireNonNull(runJdbcUrl, "runJdbcUrl");
        Objects.requireNonNull(payloadJdbcUrl, "payloadJdbcUrl");
        Objects.requireNonNull(secretKey, "secretKey");
        Objects.requireNonNull(transport, "transport");
        if (port < 0 || port > 65_535) {
            throw new IllegalArgumentException(ENV_GRPC_PORT + " must be a port number from 0 to 65535");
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
        return new HostSettings(port(env.get(ENV_GRPC_PORT)), env.getOrDefault(ENV_LEDGER_JDBC_URL, "").strip(),
                env.getOrDefault(ENV_CATALOG_JDBC_URL, "").strip(), env.getOrDefault(ENV_RUN_JDBC_URL, "").strip(),
                env.getOrDefault(ENV_PAYLOAD_JDBC_URL, "").strip(), env.getOrDefault(ENV_SECRET_KEY, ""),
                GrpcTransport.from(env));
    }

    private static int port(String value) {
        if (value == null || value.isBlank()) {
            return DEFAULT_GRPC_PORT;
        }
        try {
            return Integer.parseInt(value.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_GRPC_PORT + " must be a whole number, not \"" + value + "\"", e);
        }
    }

    /**
     * The settings with every secret left out.
     *
     * @return port, store URLs and message limit
     */
    @Override
    public String toString() {
        return "HostSettings[port=" + port + ", ledgerJdbcUrl=" + ledgerJdbcUrl + ", catalogJdbcUrl="
                + catalogJdbcUrl + ", runJdbcUrl=" + runJdbcUrl + ", payloadJdbcUrl=" + payloadJdbcUrl
                + ", maxMessageBytes=" + transport.maxMessageBytes() + "]";
    }
}
