package ai.pipestream.integration.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.DescribeSinkResponse;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListConnectorsRequest;
import ai.pipestream.integration.v1.ProbeConnectionRequest;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.integration.v1.TakePositionRequest;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Server;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The core process serves the catalog, the entity facade and the ledger on one port; its stores survive a restart. */
class IntegrationHostTest {

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();

    @TempDir
    Path dir;

    private final List<AutoCloseable> open = new ArrayList<>();
    private final List<ProbeRequest> probed = new CopyOnWriteArrayList<>();
    private final String key = randomKey();
    private Server source;
    private String endpoint;

    /** A connector and a sink that describe themselves with Duration settings and Timestamp secrets. */
    @BeforeEach
    void startSource() throws Exception {
        source = NettyServerBuilder.forPort(0)
                .addService(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
                    @Override
                    public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
                        observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                                .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                                .setSettingsType("google.protobuf.Duration")
                                .setSecretsType("google.protobuf.Timestamp").setTypes(TYPES)).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void probe(ProbeRequest request, StreamObserver<ProbeResponse> observer) {
                        probed.add(request);
                        observer.onNext(ProbeResponse.newBuilder().setOk(true).setIdentity("fake-bot").build());
                        observer.onCompleted();
                    }
                })
                .addService(new SinkServiceGrpc.SinkServiceImplBase() {
                    @Override
                    public void describeSink(DescribeSinkRequest request,
                            StreamObserver<DescribeSinkResponse> observer) {
                        observer.onNext(DescribeSinkResponse.newBuilder().setSink(SinkDescriptor.newBuilder()
                                .setSinkId("files").setDisplayName("Files")
                                .setSettingsType("google.protobuf.Duration")
                                .setSecretsType("google.protobuf.Timestamp").setTypes(TYPES)).build());
                        observer.onCompleted();
                    }
                }).build().start();
        endpoint = "localhost:" + source.getPort();
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable closeable : open.reversed()) {
            closeable.close();
        }
        source.shutdownNow().awaitTermination();
    }

    private static String randomKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return Base64.getEncoder().encodeToString(key);
    }

    private IntegrationHost host(String ledger, String catalog, String runs) throws Exception {
        IntegrationHost host = IntegrationHost.start(new HostSettings(0, ledger, catalog, runs, "", key));
        open.add(host);
        return host;
    }

    private ManagedChannel channel(IntegrationHost host) {
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", host.port()).usePlaintext().build();
        open.add(() -> channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS));
        return channel;
    }

    private void registerAndConnect(ManagedChannel channel) {
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(endpoint).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
    }

    @Test
    void servesTheCatalogAndTheLedgerOnOnePort() throws Exception {
        ManagedChannel channel = channel(host("", "", ""));

        assertThat(HealthGrpc.newBlockingStub(channel).check(HealthCheckRequest.getDefaultInstance()).getStatus())
                .isEqualTo(HealthCheckResponse.ServingStatus.SERVING);
        registerAndConnect(channel);
        Connection stored = CatalogServiceGrpc.newBlockingStub(channel)
                .getConnection(GetConnectionRequest.newBuilder().setConnectionId("conn-1").build()).getConnection();
        assertThat(stored.getConnectorId()).isEqualTo("fake");
        assertThat(stored.hasSecrets()).isFalse();
        assertThat(stored.getStoredSecretsList()).isNotEmpty();
        assertThat(LedgerServiceGrpc.newBlockingStub(channel).listAssets(ListAssetsRequest.newBuilder()
                .setConnectionId("conn-1").build()).getAssetsList()).isEmpty();
    }

    @Test
    void entityServiceProbesASavedConnectionWithTheSecretsTheCatalogHolds() throws Exception {
        ManagedChannel channel = channel(host("", "", ""));
        registerAndConnect(channel);

        assertThat(EntityServiceGrpc.newBlockingStub(channel).probeConnection(ProbeConnectionRequest.newBuilder()
                .setConnectionId("conn-1").build()).getResult().getIdentity()).isEqualTo("fake-bot");

        assertThat(probed).singleElement().satisfies(request -> assertThat(request.getConnection().getSecrets()
                .unpack(Timestamp.class).getSeconds()).isEqualTo(42));
        assertThat(CatalogServiceGrpc.newBlockingStub(channel).getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId("conn-1").build()).getConnection().getStatus())
                .isEqualTo(ConnectionStatus.CONNECTION_STATUS_READY);
    }

    @Test
    void theCatalogTakesItsSinkBindingPositionsFromTheSameLedger() throws Exception {
        ManagedChannel channel = channel(host("", "", ""));
        registerAndConnect(channel);
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger = LedgerWriteServiceGrpc.newBlockingStub(channel);
        long before = ledger.takePosition(TakePositionRequest.getDefaultInstance()).getPosition();

        catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build());
        SinkBinding binding = catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding
                .newBuilder().setBindingId("files-conn-1").setSinkId("files").setConnectionId("conn-1")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(5).build()))).build()).getBinding();

        assertThat(binding.getStartPosition()).isGreaterThan(before);
        assertThat(ledger.takePosition(TakePositionRequest.getDefaultInstance()).getPosition())
                .isGreaterThan(binding.getStartPosition());
    }

    @Test
    void sqliteStoresKeepTheCatalogAndTheLedgerAcrossARestart() throws Exception {
        String ledgerUrl = "jdbc:sqlite:" + dir.resolve("ledger.db");
        String catalogUrl = "jdbc:sqlite:" + dir.resolve("catalog.db");
        String runUrl = "jdbc:sqlite:" + dir.resolve("runs.db");
        IntegrationHost first = host(ledgerUrl, catalogUrl, runUrl);
        ManagedChannel firstChannel = channel(first);
        registerAndConnect(firstChannel);
        long taken = LedgerWriteServiceGrpc.newBlockingStub(firstChannel)
                .takePosition(TakePositionRequest.getDefaultInstance()).getPosition();
        firstChannel.shutdownNow();
        first.close();

        ManagedChannel channel = channel(host(ledgerUrl, catalogUrl, runUrl));

        assertThat(CatalogServiceGrpc.newBlockingStub(channel).listConnectors(ListConnectorsRequest
                .getDefaultInstance()).getConnectorsList()).singleElement()
                .satisfies(connector -> assertThat(connector.getConnector().getConnectorId()).isEqualTo("fake"));
        assertThat(CatalogServiceGrpc.newBlockingStub(channel).getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId("conn-1").build()).getConnection().getStoredSecretsList()).isNotEmpty();
        assertThat(LedgerWriteServiceGrpc.newBlockingStub(channel)
                .takePosition(TakePositionRequest.getDefaultInstance()).getPosition()).isGreaterThan(taken);
    }

    @Test
    void settingsComeFromTheEnvironment() {
        HostSettings settings = HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_LEDGER_JDBC_URL, " jdbc:sqlite:/data/ledger.db ",
                HostSettings.ENV_RUN_JDBC_URL, "jdbc:sqlite:/data/runs.db",
                HostSettings.ENV_PAYLOAD_JDBC_URL, "jdbc:sqlite:/data/payloads.db"));

        assertThat(settings.port()).isEqualTo(HostSettings.DEFAULT_GRPC_PORT);
        assertThat(settings.ledgerJdbcUrl()).isEqualTo("jdbc:sqlite:/data/ledger.db");
        assertThat(settings.catalogJdbcUrl()).isEmpty();
        assertThat(settings.runJdbcUrl()).isEqualTo("jdbc:sqlite:/data/runs.db");
        assertThat(settings.payloadJdbcUrl()).isEqualTo("jdbc:sqlite:/data/payloads.db");
        assertThat(settings.toString()).doesNotContain(key);
    }

    @Test
    void theProcessDoesNotStartWithoutAUsableKeyOrPort() {
        assertThatThrownBy(() -> HostSettings.from(Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(HostSettings.ENV_SECRET_KEY);
        assertThatThrownBy(() -> HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_GRPC_PORT, "ninety")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(HostSettings.ENV_GRPC_PORT);
        assertThatThrownBy(() -> HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_GRPC_PORT, "70000")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("65535");
        assertThatThrownBy(() -> IntegrationHost.start(new HostSettings(0, "", "", "", "",
                Base64.getEncoder().encodeToString(new byte[16]))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("32 bytes");
    }
}
