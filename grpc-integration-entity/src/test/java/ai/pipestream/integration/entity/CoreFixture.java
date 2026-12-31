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
import ai.pipestream.server.GrpcTransport;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.BindableService;
import io.grpc.ForwardingServerCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.security.SecureRandom;
import java.sql.SQLException;
import java.time.InstantSource;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;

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
    final RunStore runs = observed(new MemoryRunStore(InstantSource.system()));
    /** Called with the run store after each of its methods returned, on the caller's thread. */
    volatile BiConsumer<String, RunStore> afterRunStoreCall = (method, store) -> { };
    final PayloadStore payloads = new MemoryPayloadStore();
    /** The name of every LedgerWriteService call made, in order. */
    final List<String> ledgerWrites = new CopyOnWriteArrayList<>();
    /** The LedgerWriteService call that fails with INTERNAL, by name; empty = none. */
    volatile String failingLedgerWrite = "";
    /** The messages the failing call answers before it fails. */
    volatile int answersBeforeFailure;
    /** Runs before the ledger answers a message of a LedgerWriteService call. */
    volatile Consumer<Object> beforeLedgerAnswer = message -> { };

    /**
     * Starts the core around a connector, which it reaches in process, as it does every hook and sink.
     *
     * @param connectorService the connector under test
     * @param secrets the secrets of the connection
     * @param hookTimeout the deadline of a hook that names none
     */
    CoreFixture(BindableService connectorService, Message secrets, java.time.Duration hookTimeout)
            throws IOException, SQLException {
        this(connectorService, secrets, hookTimeout, null, Ledger.DEFAULT_BATCH_SIZE,
                EntityGrpcService.DEFAULT_RUN_LOG_FRAMES,
                EntityGrpcService.DEFAULT_DELIVERIES_IN_FLIGHT);
    }

    /**
     * Starts the core around a connector with a ledger that works through its rows in batches of a size.
     *
     * @param connectorService the connector under test
     * @param ledgerBatchSize the ledger's batch size
     */
    CoreFixture(BindableService connectorService, int ledgerBatchSize) throws IOException, SQLException {
        this(connectorService, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5), null,
                ledgerBatchSize, EntityGrpcService.DEFAULT_RUN_LOG_FRAMES,
                EntityGrpcService.DEFAULT_DELIVERIES_IN_FLIGHT);
    }

    /**
     * Starts the core around a connector with run logs that are pruned.
     *
     * @param connectorService the connector under test
     * @param runLogFrames the newest frames each run's log keeps
     * @return the core
     */
    static CoreFixture pruning(BindableService connectorService, int runLogFrames)
            throws IOException, SQLException {
        return new CoreFixture(connectorService, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5),
                null, Ledger.DEFAULT_BATCH_SIZE, runLogFrames, EntityGrpcService.DEFAULT_DELIVERIES_IN_FLIGHT);
    }

    /**
     * Starts the core around a connector with a number of deliveries in flight.
     *
     * @param connectorService the connector under test
     * @param ledgerBatchSize the ledger's batch size
     * @param deliveriesInFlight the most deliveries of a binding in flight at once
     * @return the core
     */
    static CoreFixture delivering(BindableService connectorService, int ledgerBatchSize, int deliveriesInFlight)
            throws IOException, SQLException {
        return new CoreFixture(connectorService, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5),
                null, ledgerBatchSize, EntityGrpcService.DEFAULT_RUN_LOG_FRAMES, deliveriesInFlight);
    }

    /**
     * Starts the core around a connector on a port, where gRPC enforces message sizes.
     *
     * @param connectorService the connector under test, which accepts messages of any size
     * @param transport the core's transport, for its channels to connectors, hooks and sinks
     */
    CoreFixture(BindableService connectorService, GrpcTransport transport) throws IOException, SQLException {
        this(connectorService, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5), transport,
                Ledger.DEFAULT_BATCH_SIZE, EntityGrpcService.DEFAULT_RUN_LOG_FRAMES,
                EntityGrpcService.DEFAULT_DELIVERIES_IN_FLIGHT);
    }

    private CoreFixture(BindableService connectorService, Message secrets, java.time.Duration hookTimeout,
            GrpcTransport transport, int ledgerBatchSize, int runLogFrames, int deliveriesInFlight) throws IOException, SQLException {
        String ledgerName = InProcessServerBuilder.generateName();
        store = new Ledger(ledgerBatchSize);
        ledgerServer = InProcessServerBuilder.forName(ledgerName).executor(executor)
                .addService(new LedgerGrpcService(store))
                .addService(ServerInterceptors.intercept(new LedgerWriteGrpcService(store), ledgerWriteCalls()))
                .build().start();
        ledgerChannel = InProcessChannelBuilder.forName(ledgerName).build();
        ledger = LedgerServiceGrpc.newBlockingStub(ledgerChannel);
        ledgerWrite = LedgerWriteServiceGrpc.newBlockingStub(ledgerChannel);
        String connectorName = InProcessServerBuilder.generateName();
        ServerBuilder<?> connectorBuilder = transport == null ? InProcessServerBuilder.forName(connectorName)
                : GrpcTransport.from(Map.of(GrpcTransport.ENV_SECURITY, "plaintext")).server(0);
        connector = connectorBuilder.executor(executor).addService(connectorService).build().start();
        String endpoint = transport == null ? connectorName : "localhost:" + connector.getPort();
        Function<String, ManagedChannel> endpoints = transport == null
                // A status has its cause on a channel to a port as well, when the channel itself fails.
                ? target -> InProcessChannelBuilder.forName(target).propagateCauseWithStatus(true).build()
                : target -> transport.channel(target).build();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        catalog = Catalog.builder().seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(key)))
                .ledger(LedgerPositions.over(ledgerChannel))
                .endpoints(endpoints).transformCompiler(new CelTransformCompiler()).build();
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(endpoint).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId(CONNECTION).setConnectorId("fake").setDisplayName("One")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(secrets))).build());
        service = new EntityGrpcService(catalog, ledgerChannel, runs, runLogFrames,
                EntityGrpcService.DEFAULT_RUN_RETENTION, payloads, endpoints, hookTimeout, deliveriesInFlight);
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).executor(executor)
                .addService(ServerInterceptors.intercept(service, new HookChain())).build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        stub = EntityServiceGrpc.newBlockingStub(channel);
    }

    /** Keeps the name of every call and fails the one a test names. */
    private ServerInterceptor ledgerWriteCalls() {
        return new ServerInterceptor() {
            @Override
            public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call, Metadata headers,
                    ServerCallHandler<Q, R> next) {
                String name = call.getMethodDescriptor().getBareMethodName();
                ledgerWrites.add(name);
                if (name.equals(failingLedgerWrite) && answersBeforeFailure == 0) {
                    call.close(refused(name), new Metadata());
                    return new ServerCall.Listener<>() {
                    };
                }
                return next.startCall(new ForwardingServerCall.SimpleForwardingServerCall<>(call) {

                    private int answers;

                    @Override
                    public void sendMessage(R message) {
                        beforeLedgerAnswer.accept(message);
                        answers++;
                        super.sendMessage(message);
                    }

                    @Override
                    public void close(Status status, Metadata trailers) {
                        super.close(name.equals(failingLedgerWrite) && answers == answersBeforeFailure
                                ? refused(name) : status, trailers);
                    }
                }, headers);
            }
        };
    }

    private RunStore observed(RunStore store) {
        return (RunStore) Proxy.newProxyInstance(RunStore.class.getClassLoader(), new Class<?>[] {RunStore.class},
                (proxy, method, arguments) -> {
                    Object answer;
                    try {
                        answer = method.invoke(store, arguments);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    afterRunStoreCall.accept(method.getName(), store);
                    return answer;
                });
    }

    private static Status refused(String name) {
        return Status.INTERNAL.withDescription("ledger refused " + name);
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
