package ai.pipestream.integration.catalog;

import ai.pipestream.integration.catalog.CatalogFixtures.TestClock;
import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.ledger.LedgerGrpcService;
import ai.pipestream.integration.ledger.LedgerWriteGrpcService;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.DescribeSinkResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.SinkRegistration;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.integration.v1.Transform;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

/**
 * A catalog over a fresh store, a real ledger behind an in-process channel
 * and endpoints that tests serve fake connectors and sinks on.
 */
abstract class CatalogTestBase {

    /** A base64 AES-256 key of the tests. */
    static final String KEY = Base64.getEncoder().encodeToString(new byte[32]);

    final TestClock clock = new TestClock();
    final List<String> ledgerCalls = new ArrayList<>();
    final FakeCompiler compiler = new FakeCompiler();
    private final String prefix = UUID.randomUUID() + "-";
    private final Map<String, Server> servers = new HashMap<>();
    private final Map<String, FakeConnector> connectors = new HashMap<>();
    private final Map<String, FakeSink> sinks = new HashMap<>();
    private final Ledger ledgerRows = new Ledger(1);
    ManagedChannel ledgerChannel;
    CatalogStore store;
    Catalog catalog;

    /** A connector that describes itself with whatever the test last set. */
    static final class FakeConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        volatile ConnectorDescriptor descriptor;
        volatile int calls;
        /** When set, Describe fails with it. */
        volatile Status failure;

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            calls++;
            if (failure != null) {
                observer.onError(failure.asRuntimeException());
                return;
            }
            observer.onNext(DescribeResponse.newBuilder().setConnector(descriptor).build());
            observer.onCompleted();
        }
    }

    /** A sink that describes itself with whatever the test last set. */
    static final class FakeSink extends SinkServiceGrpc.SinkServiceImplBase {

        volatile SinkDescriptor descriptor;
        /** When set, DescribeSink fails with it. */
        volatile Status failure;

        @Override
        public void describeSink(DescribeSinkRequest request, StreamObserver<DescribeSinkResponse> observer) {
            if (failure != null) {
                observer.onError(failure.asRuntimeException());
                return;
            }
            observer.onNext(DescribeSinkResponse.newBuilder().setSink(descriptor).build());
            observer.onCompleted();
        }
    }

    /** A compiler that accepts every transform until a test tells it what to refuse. */
    static final class FakeCompiler implements TransformCompiler {

        String refusal = "";
        final List<Transform> compiled = new ArrayList<>();
        final List<String> resolved = new ArrayList<>();

        @Override
        public void compile(Transform transform, Function<String, Descriptor> types) {
            if (!refusal.isEmpty()) {
                throw new IllegalArgumentException(refusal);
            }
            compiled.add(transform);
            String source = transform.getDefinitionCase() == Transform.DefinitionCase.MAPPING
                    ? transform.getMapping().getSourceType()
                    : transform.getProjection().getSourceType();
            resolved.add(types.apply(source).getFullName());
        }
    }

    CatalogStore openStore() throws Exception {
        return new MemoryCatalogStore();
    }

    @BeforeEach
    void start() throws Exception {
        serve("ledger", new LedgerWriteGrpcService(ledgerRows), new LedgerGrpcService(ledgerRows));
        ledgerChannel = InProcessChannelBuilder.forName(prefix + "ledger").directExecutor().build();
        store = openStore();
        catalog = build(store);
    }

    /** A catalog over a store, wired like the one of the test. */
    Catalog build(CatalogStore over) throws Exception {
        LedgerPositions real = LedgerPositions.over(ledgerChannel);
        return Catalog.builder()
                .store(over)
                .seal(AesGcmSeal.fromBase64(KEY))
                .ledger(new LedgerPositions() {
                    @Override
                    public long take() {
                        ledgerCalls.add("take");
                        return real.take();
                    }

                    @Override
                    public void refreshAccess(String connectionId) {
                        ledgerCalls.add("refresh " + connectionId);
                        real.refreshAccess(connectionId);
                    }
                })
                // A status has its cause on a channel to a port as well, when the channel itself fails.
                .endpoints(target -> InProcessChannelBuilder.forName(prefix + target).directExecutor()
                        .propagateCauseWithStatus(true).build())
                .transformCompiler(compiler)
                .clock(clock)
                .build();
    }

    @AfterEach
    void stop() {
        catalog.close();
        ledgerChannel.shutdownNow();
        servers.values().forEach(Server::shutdownNow);
        ledgerRows.close();
    }

    /** Serves a connector on an endpoint, or changes what the one there describes. */
    FakeConnector connector(String endpoint, ConnectorDescriptor.Builder descriptor) throws Exception {
        FakeConnector fake = connectors.get(endpoint);
        if (fake == null) {
            fake = new FakeConnector();
            connectors.put(endpoint, fake);
            fake.descriptor = descriptor.build();
            serve(endpoint, fake);
        }
        fake.descriptor = descriptor.build();
        return fake;
    }

    /** Serves a sink on an endpoint, or changes what the one there describes. */
    FakeSink sink(String endpoint, SinkDescriptor.Builder descriptor) throws Exception {
        FakeSink fake = sinks.get(endpoint);
        if (fake == null) {
            fake = new FakeSink();
            sinks.put(endpoint, fake);
            fake.descriptor = descriptor.build();
            serve(endpoint, fake);
        }
        fake.descriptor = descriptor.build();
        return fake;
    }

    void serve(String endpoint, BindableService... services) throws Exception {
        InProcessServerBuilder server = InProcessServerBuilder.forName(prefix + endpoint).directExecutor();
        for (BindableService service : services) {
            server.addService(service);
        }
        servers.put(endpoint, server.build().start());
    }

    /** A channel to something a test serves. */
    ManagedChannel channel(String endpoint) {
        return InProcessChannelBuilder.forName(prefix + endpoint).directExecutor().build();
    }

    /** Serves a connector on an endpoint and registers it. */
    ConnectorRegistration register(String endpoint, ConnectorDescriptor.Builder descriptor) throws Exception {
        connector(endpoint, descriptor);
        return catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(endpoint).build())
                .getRegistration();
    }

    /** Serves a sink on an endpoint and registers it. */
    SinkRegistration registerSink(String endpoint, SinkDescriptor.Builder descriptor) throws Exception {
        sink(endpoint, descriptor);
        return catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build())
                .getRegistration();
    }

    /** Creates a connection of the "confluence" connector with a token. */
    Connection connect(String id) {
        return catalog.createConnection(CreateConnectionRequest.newBuilder()
                .setConnection(Connection.newBuilder()
                        .setConnectionId(id)
                        .setConnectorId("confluence")
                        .setDisplayName("Site " + id)
                        .setSettings(CatalogFixtures.settings("https://" + id + ".example"))
                        .setSecrets(CatalogFixtures.secrets(Map.of("token", "token-of-" + id))))
                .build()).getConnection();
    }

    /** The secrets the catalog would hand to the connector of a connection. */
    Any storedSecrets(String connectionId) {
        return catalog.context(connectionId).getSecrets();
    }
}
