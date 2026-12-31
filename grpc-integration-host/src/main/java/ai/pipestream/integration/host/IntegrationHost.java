package ai.pipestream.integration.host;

import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.catalog.CatalogGrpcService;
import ai.pipestream.integration.catalog.LedgerPositions;
import ai.pipestream.integration.entity.CelTransformCompiler;
import ai.pipestream.integration.entity.EntityGrpcService;
import ai.pipestream.integration.entity.HookChain;
import ai.pipestream.integration.entity.PayloadStore;
import ai.pipestream.integration.entity.RunStore;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerGrpcService;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.server.FlowControlInterceptor;
import ai.pipestream.server.GrpcTransport;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.protobuf.services.ProtoReflectionServiceV1;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * One running core process: the ledger and the catalog, served as
 * {@code CatalogService}, {@code EntityService} and {@code LedgerService} on
 * one port with health and reflection. The catalog and {@code EntityService}
 * reach the ledger on an in-process channel, the only one that serves
 * {@code LedgerWriteService}. The server and the channels to connectors,
 * hooks and sinks are built by the {@link GrpcTransport} of the settings: it
 * encrypts them, authenticates the callers of the port, sends the core's call
 * token with every call it makes, and its message limit is the largest entity
 * the core can record.
 */
public final class IntegrationHost implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(IntegrationHost.class.getName());

    private final Deque<AutoCloseable> opened;
    private final Server server;

    private IntegrationHost(Deque<AutoCloseable> opened, Server server) {
        this.opened = opened;
        this.server = server;
    }

    /**
     * Opens the stores and starts serving.
     *
     * @param settings the port, the store URLs, the secret key and the transport
     * @return the running host
     * @throws IOException when the port cannot be bound
     * @throws SQLException when a store cannot be opened
     * @throws IllegalArgumentException when the secret key is not base64 of
     *     32 bytes, or the transport has too few settings for a server
     */
    public static IntegrationHost start(HostSettings settings) throws IOException, SQLException {
        AesGcmSeal seal = AesGcmSeal.fromBase64(settings.secretKey());
        GrpcTransport transport = settings.transport();
        ServerBuilder<?> builder = transport.server(settings.port());
        Function<String, ManagedChannel> endpoints = target -> transport.channel(target).build();
        Deque<AutoCloseable> opened = new ArrayDeque<>();
        try {
            Ledger ledger = settings.ledgerJdbcUrl().isEmpty() ? new Ledger(settings.ledgerBatchSize())
                    : Ledger.open(settings.ledgerJdbcUrl(), settings.ledgerBatchSize());
            opened.push(ledger);
            String name = InProcessServerBuilder.generateName();
            ExecutorService ledgerCalls = Executors.newVirtualThreadPerTaskExecutor();
            opened.push(ledgerCalls::shutdownNow);
            Server ledgerServer = InProcessServerBuilder.forName(name).executor(ledgerCalls)
                    .addService(new LedgerGrpcService(ledger))
                    .addService(new LedgerWriteGrpcService(ledger)).build().start();
            opened.push(() -> stop(ledgerServer));
            ManagedChannel ledgerChannel = InProcessChannelBuilder.forName(name).build();
            opened.push(() -> ledgerChannel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
            Catalog.Builder catalog = Catalog.builder().seal(seal).ledger(LedgerPositions.over(ledgerChannel))
                    .endpoints(endpoints).transformCompiler(new CelTransformCompiler());
            if (!settings.catalogJdbcUrl().isEmpty()) {
                catalog.jdbc(settings.catalogJdbcUrl());
            }
            Catalog built = catalog.build();
            opened.push(built);
            RunStore runs = RunStore.open(settings.runJdbcUrl());
            opened.push(runs);
            PayloadStore payloads = PayloadStore.open(settings.payloadJdbcUrl());
            opened.push(payloads);
            EntityGrpcService entities = new EntityGrpcService(built, ledgerChannel, runs,
                    settings.runLogFrames(), settings.runRetention(), payloads, endpoints,
                    EntityGrpcService.DEFAULT_HOOK_TIMEOUT, settings.deliveriesInFlight());
            opened.push(entities);
            ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
            opened.push(calls::shutdownNow);
            HealthStatusManager health = new HealthStatusManager();
            FlowControlInterceptor flow = new FlowControlInterceptor();
            Server server = builder.executor(calls)
                    .addService(ServerInterceptors.intercept(new CatalogGrpcService(built), flow))
                    .addService(ServerInterceptors.intercept(entities, flow, new HookChain()))
                    .addService(ServerInterceptors.intercept(new LedgerGrpcService(ledger), flow))
                    .addService(health.getHealthService())
                    .addService(ProtoReflectionServiceV1.newInstance())
                    .build().start();
            opened.push(() -> stop(server));
            entities.resumeRuns();
            entities.startRunRetention();
            entities.startPostHooks();
            entities.startDeliveries();
            health.setStatus("", HealthCheckResponse.ServingStatus.SERVING);
            return new IntegrationHost(opened, server);
        } catch (IOException | SQLException | RuntimeException e) {
            closeAll(opened, e);
            throw e;
        }
    }

    /**
     * The port the host listens on.
     *
     * @return the bound port
     */
    public int port() {
        return server.getPort();
    }

    /**
     * Waits until the server has stopped.
     *
     * @throws InterruptedException when the wait is interrupted
     */
    public void awaitTermination() throws InterruptedException {
        server.awaitTermination();
    }

    /** Stops serving, then closes the catalog and the ledger. */
    @Override
    public void close() {
        RuntimeException failed = closeAll(opened, null);
        if (failed != null) {
            throw failed;
        }
    }

    private static void stop(Server server) throws InterruptedException {
        server.shutdown();
        if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
            server.shutdownNow();
        }
    }

    /** Closes what was opened, last first; returns the first failure, added to {@code cause} when one is given. */
    private static RuntimeException closeAll(Deque<AutoCloseable> opened, Exception cause) {
        RuntimeException failed = null;
        while (!opened.isEmpty()) {
            try {
                opened.pop().close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                LOG.log(System.Logger.Level.WARNING, "closing the core process failed: {0}", e.toString());
                if (cause != null) {
                    cause.addSuppressed(e);
                } else if (failed == null) {
                    failed = new IllegalStateException("closing the core process failed", e);
                } else {
                    failed.addSuppressed(e);
                }
            }
        }
        return failed;
    }
}
