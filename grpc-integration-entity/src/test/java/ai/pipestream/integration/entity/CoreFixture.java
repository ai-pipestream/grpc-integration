package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.catalog.LedgerPositions;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerGrpcService;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Message;
import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.util.Base64;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * The core in process for a test: a ledger in memory, a catalog that takes
 * its positions from it, a connector under test registered as "fake" with
 * connection "conn-1", and {@code EntityService} over all of them.
 */
final class CoreFixture implements AutoCloseable {

    /** The connection every test uses. */
    static final String CONNECTION = "conn-1";

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Ledger store;
    private final Server ledgerServer;
    private final ManagedChannel ledgerChannel;
    private final Server connector;
    private final Server server;
    private final ManagedChannel channel;
    final Catalog catalog;
    final EntityGrpcService service;
    final EntityServiceGrpc.EntityServiceBlockingStub stub;
    final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    final RunStore runs = new MemoryRunStore();
    final PayloadStore payloads = new MemoryPayloadStore();

    /**
     * Starts the core around a connector.
     *
     * @param connectorService the connector under test
     * @param secrets the secrets of the connection
     * @param hookTimeout the deadline of a hook that names none
     */
    CoreFixture(BindableService connectorService, Message secrets, java.time.Duration hookTimeout)
            throws IOException, SQLException {
        String suffix = InProcessServerBuilder.generateName();
        String ledgerName = "ledger-" + suffix;
        store = new Ledger();
        ledgerServer = InProcessServerBuilder.forName(ledgerName).executor(executor)
                .addService(new LedgerGrpcService(store)).addService(new LedgerWriteGrpcService(store))
                .build().start();
        ledgerChannel = InProcessChannelBuilder.forName(ledgerName).build();
        ledger = LedgerServiceGrpc.newBlockingStub(ledgerChannel);
        ledgerWrite = LedgerWriteServiceGrpc.newBlockingStub(ledgerChannel);
        String connectorName = "connector-" + suffix;
        connector = InProcessServerBuilder.forName(connectorName).executor(executor).addService(connectorService)
                .build().start();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        catalog = Catalog.builder().seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(key)))
                .ledger(LedgerPositions.over(ledgerChannel))
                .endpoints(target -> InProcessChannelBuilder.forName(target).build()).build();
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(connectorName).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId(CONNECTION).setConnectorId("fake").setDisplayName("One")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(secrets))).build());
        service = new EntityGrpcService(catalog, ledgerChannel, runs, payloads,
                target -> InProcessChannelBuilder.forName(target).build(), hookTimeout);
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).executor(executor)
                .addService(ServerInterceptors.intercept(service, new HookChain())).build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        stub = EntityServiceGrpc.newBlockingStub(channel);
    }

    /**
     * The channel to the entity service, for stubs of other shapes.
     *
     * @return the channel
     */
    ManagedChannel channel() {
        return channel;
    }

    @Override
    public void close() {
        channel.shutdownNow();
        server.shutdownNow();
        service.close();
        runs.close();
        payloads.close();
        catalog.close();
        connector.shutdownNow();
        ledgerChannel.shutdownNow();
        ledgerServer.shutdownNow();
        store.close();
        executor.shutdownNow();
    }
}
