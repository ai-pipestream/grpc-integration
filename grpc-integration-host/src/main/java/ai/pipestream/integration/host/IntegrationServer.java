package ai.pipestream.integration.host;

/**
 * Starts the core process from environment variables (see {@link HostSettings})
 * and serves until the process is stopped.
 */
public final class IntegrationServer {

    private static final System.Logger LOG = System.getLogger(IntegrationServer.class.getName());

    private IntegrationServer() {
    }

    /**
     * Starts the host and blocks until shutdown.
     *
     * @param args unused
     * @throws Exception when the host cannot start or the wait is interrupted
     */
    public static void main(String[] args) throws Exception {
        HostSettings settings = HostSettings.from(System.getenv());
        IntegrationHost host = IntegrationHost.start(settings);
        Runtime.getRuntime().addShutdownHook(new Thread(host::close, "integration-shutdown"));
        LOG.log(System.Logger.Level.INFO, "grpc-integration core listening on port {0} (ledger {1}, catalog {2},"
                + " {3})", Integer.toString(host.port()), store(settings.ledgerJdbcUrl()),
                store(settings.catalogJdbcUrl()), settings.transport());
        host.awaitTermination();
    }

    private static String store(String jdbcUrl) {
        return jdbcUrl.isEmpty() ? "in memory" : jdbcUrl;
    }
}
