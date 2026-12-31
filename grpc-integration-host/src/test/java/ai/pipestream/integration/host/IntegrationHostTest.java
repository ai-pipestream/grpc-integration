package ai.pipestream.integration.host;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.ledger.Ledger;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.DeliveryState;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DescribeSinkRequest;
import ai.pipestream.integration.v1.DescribeSinkResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListConnectorsRequest;
import ai.pipestream.integration.v1.ListSinkBindingStatesRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ProbeConnectionRequest;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.SinkBindingState;
import ai.pipestream.integration.v1.SinkDescriptor;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.TakePositionRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.server.EntitySizeGuard;
import ai.pipestream.server.GrpcTransport;
import ai.pipestream.server.TestAuthority;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.BytesValue;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.CallOptions;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthCheckResponse;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.reflection.v1.ServerReflectionGrpc;
import io.grpc.reflection.v1.ServerReflectionRequest;
import io.grpc.reflection.v1.ServiceResponse;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The core process serves the catalog, the entity facade and the ledger's
 * reads on one port; its stores survive a restart.
 */
class IntegrationHostTest {

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(BytesValue.getDescriptor().getFile().toProto())
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();

    private static final int MIB = 1024 * 1024;
    private static final GrpcTransport TRANSPORT = GrpcTransport.from(
            Map.of(GrpcTransport.ENV_SECURITY, "plaintext"));

    @TempDir
    Path dir;

    private final List<AutoCloseable> open = new ArrayList<>();
    private final List<ProbeRequest> probed = new CopyOnWriteArrayList<>();
    private final BlockingQueue<DeliverRequest> delivered = new LinkedBlockingQueue<>();
    private volatile List<ExtractEvent> extracted = List.of();
    private volatile String sinkFailure = "";
    private final String key = randomKey();
    private Server source;
    private String endpoint;

    /**
     * A connector and a sink that describe themselves with Duration settings
     * and Timestamp secrets. The connector's kind page carries a BytesValue;
     * Extract streams {@link #extracted} through the size guard. The sink
     * keeps every delivery and acks it, or answers UNAVAILABLE while
     * {@link #sinkFailure} is set.
     */
    @BeforeEach
    void startSource() throws Exception {
        source = TRANSPORT.server(0)
                .addService(ServerInterceptors.intercept(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
                    @Override
                    public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
                        observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                                .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                                .setSettingsType("google.protobuf.Duration")
                                .setSecretsType("google.protobuf.Timestamp").setTypes(TYPES)
                                .addKinds(EntityKind.newBuilder().setKind("page").setTopLevel(true)
                                        .setPayloadType("google.protobuf.BytesValue")
                                        .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT))))
                                .build());
                        observer.onCompleted();
                    }

                    @Override
                    public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
                        extracted.forEach(event -> observer.onNext(
                                ExtractResponse.newBuilder().setEvent(event).build()));
                        observer.onCompleted();
                    }

                    @Override
                    public void probe(ProbeRequest request, StreamObserver<ProbeResponse> observer) {
                        probed.add(request);
                        observer.onNext(ProbeResponse.newBuilder().setOk(true).setIdentity("fake-bot").build());
                        observer.onCompleted();
                    }
                }, new EntitySizeGuard(TRANSPORT)))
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

                    @Override
                    public StreamObserver<DeliverRequest> deliver(StreamObserver<DeliverResponse> observer) {
                        return new StreamObserver<>() {
                            @Override
                            public void onNext(DeliverRequest request) {
                                String failure = sinkFailure;
                                if (!failure.isEmpty()) {
                                    observer.onNext(DeliverResponse.newBuilder()
                                            .setDeliveryId(request.getDeliveryId()).setError(unavailable(failure))
                                            .build());
                                    return;
                                }
                                delivered.add(request);
                                observer.onNext(DeliverResponse.newBuilder().setDeliveryId(request.getDeliveryId())
                                        .setAck(DeliveryAck.newBuilder().setReceipt("kept")).build());
                            }

                            @Override
                            public void onError(Throwable failure) {
                                // the core closed the stream
                            }

                            @Override
                            public void onCompleted() {
                                observer.onCompleted();
                            }
                        };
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
        return host(new HostSettings(0, ledger, Ledger.DEFAULT_BATCH_SIZE, catalog, runs,
                HostSettings.DEFAULT_RUN_LOG_FRAMES, HostSettings.DEFAULT_RUN_RETENTION,
                HostSettings.DEFAULT_DELIVERIES_IN_FLIGHT, "", key, TRANSPORT));
    }

    private IntegrationHost host(HostSettings settings) throws Exception {
        IntegrationHost host = IntegrationHost.start(settings);
        open.add(host);
        return host;
    }

    private ManagedChannel channel(IntegrationHost host) {
        ManagedChannel channel = TRANSPORT.channel("localhost:" + host.port()).build();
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
        long before = recordedAt(channel, "P1");

        SinkBinding binding = bindTheSink(channel);

        assertThat(binding.getStartPosition()).isGreaterThan(before);
        assertThat(recordedAt(channel, "P2")).isGreaterThan(binding.getStartPosition());
    }

    /** Records a page through a run and returns the ledger's position of its row. */
    private long recordedAt(ManagedChannel channel, String nativeId) {
        extracted = List.of(page(nativeId, 10), passCompleted(1));
        String runId = startExtract(channel);
        follow(channel, runId);
        assertThat(run(channel, runId).getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        return LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder()
                .setRef(pageRef(nativeId)).build()).getAsset().getRowVersion();
    }

    @Test
    void theLedgersWriteServiceIsNotOnThePortWhileRunsRecordThroughIt() throws Exception {
        ManagedChannel channel = channel(host("", "", ""));
        registerAndConnect(channel);

        assertThat(recordedAt(channel, "P1")).isPositive();

        assertThatThrownBy(() -> LedgerWriteServiceGrpc.newBlockingStub(channel)
                .takePosition(TakePositionRequest.getDefaultInstance()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, refused -> assertThat(refused.getStatus()
                        .getCode()).isEqualTo(Status.Code.UNIMPLEMENTED));
        assertThat(ClientCalls.blockingServerStreamingCall(channel, ServerReflectionGrpc
                .getServerReflectionInfoMethod(), CallOptions.DEFAULT, ServerReflectionRequest.newBuilder()
                .setListServices("").build()).next().getListServicesResponse().getServiceList())
                .extracting(ServiceResponse::getName).containsExactlyInAnyOrder(CatalogServiceGrpc.SERVICE_NAME,
                        EntityServiceGrpc.SERVICE_NAME, LedgerServiceGrpc.SERVICE_NAME, HealthGrpc.SERVICE_NAME,
                        ServerReflectionGrpc.SERVICE_NAME);
    }

    private SinkBinding bindTheSink(ManagedChannel channel) {
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build());
        return catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding
                .newBuilder().setBindingId("files-conn-1").setSinkId("files").setConnectionId("conn-1")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(5).build()))).build()).getBinding();
    }

    private static EntityRef pageRef(String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1").setKind("page")
                .setNativeId(nativeId).build();
    }

    /** An upsert of a page with a payload of {@code size} bytes. */
    private static ExtractEvent page(String nativeId, int size) {
        byte[] bytes = new byte[size];
        new Random(size).nextBytes(bytes);
        Timestamp at = Timestamp.newBuilder().setSeconds(1_800_000_000L).build();
        return ExtractEvent.newBuilder().setChange(Change.newBuilder().setChangeId("c-" + nativeId)
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                .setOccurredAt(at).setEntity(Entity.newBuilder().setRef(pageRef(nativeId)).setRevisionId("r1")
                        .setObservedAt(at).setPayload(Any.pack(BytesValue.of(ByteString.copyFrom(bytes))))))
                .build();
    }

    private static ExtractEvent passCompleted(long pages) {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                .putEntityCounts("page", pages)).build();
    }

    /** Follows a run to its end and returns the connector frames of its log. */
    private static List<ExtractEvent> follow(ManagedChannel channel, String runId) {
        List<ExtractEvent> frames = new ArrayList<>();
        EntityServiceGrpc.newBlockingStub(channel).withDeadlineAfter(30, TimeUnit.SECONDS)
                .watchRun(WatchRunRequest.newBuilder().setRunId(runId).build())
                .forEachRemaining(frame -> {
                    if (frame.hasConnector()) {
                        frames.add(frame.getConnector());
                    }
                });
        return frames;
    }

    private static String startExtract(ManagedChannel channel) {
        return EntityServiceGrpc.newBlockingStub(channel).startExtract(StartExtractRequest.newBuilder()
                .setConnectionId("conn-1").build()).getRun().getRunId();
    }

    private static Run run(ManagedChannel channel, String runId) {
        return EntityServiceGrpc.newBlockingStub(channel).getRun(GetRunRequest.newBuilder().setRunId(runId).build())
                .getRun();
    }

    @Test
    void anEntityOverGrpcsOwnDefaultSizeIsRecordedAndDeliveredWhole() throws Exception {
        ManagedChannel channel = channel(host("", "", ""));
        registerAndConnect(channel);
        bindTheSink(channel);
        Entity page = page("P1", 6 * MIB).getChange().getEntity();
        extracted = List.of(page("P1", 6 * MIB), passCompleted(1));

        String runId = startExtract(channel);
        follow(channel, runId);

        assertThat(run(channel, runId).getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(run(channel, runId).getErrors()).isZero();
        Asset row = LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder()
                .setRef(pageRef("P1")).build()).getAsset();
        assertThat(row.getRevisionId()).isEqualTo("r1");
        DeliverRequest delivery = delivered.poll(30, TimeUnit.SECONDS);
        assertThat(delivery).isNotNull();
        assertThat(delivery.getSerializedSize()).isGreaterThan(6 * MIB);
        assertThat(delivery.getChange().getEntity().getPayload().equals(page.getPayload())).isTrue();
    }

    private static com.google.rpc.Status unavailable(String message) {
        return com.google.rpc.Status.newBuilder().setCode(Status.Code.UNAVAILABLE.value()).setMessage(message).build();
    }

    /** Waits until the core lists the bound sink's binding in a state a test waits for, at most 30 seconds. */
    private static SinkBindingState listed(ManagedChannel channel, Predicate<SinkBindingState> reached)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {
            List<SinkBindingState> states = EntityServiceGrpc.newBlockingStub(channel)
                    .listSinkBindingStates(ListSinkBindingStatesRequest.getDefaultInstance()).getStatesList();
            assertThat(states).extracting(SinkBindingState::getBindingId).containsExactly("files-conn-1");
            if (reached.test(states.getFirst())) {
                return states.getFirst();
            }
            assertThat(System.nanoTime()).as("waiting for another state than " + states).isLessThan(deadline);
            Thread.sleep(10);
        }
    }

    @Test
    void aBindingIsListedAsPausedWhileItsSinkIsUnavailableAndAsDeliveringOnceItTakesTheRow() throws Exception {
        ManagedChannel channel = channel(host("", "", ""));
        registerAndConnect(channel);
        bindTheSink(channel);
        sinkFailure = "disk full";
        recordedAt(channel, "P1");

        SinkBindingState paused = listed(channel, SinkBindingState::hasPause);

        assertThat(paused.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_PAUSED);
        assertThat(paused.hasLastDeliveredAt()).isFalse();
        assertThat(paused.getPause().getFailedTries()).isPositive();
        assertThat(paused.getPause().getLastFailure()).isEqualTo(unavailable("disk full"));

        sinkFailure = "";
        SinkBindingState delivering = listed(channel, SinkBindingState::hasLastDeliveredAt);

        assertThat(delivered).hasSize(1);
        assertThat(delivering.getState()).isEqualTo(DeliveryState.DELIVERY_STATE_DELIVERING);
        assertThat(delivering.hasPause()).isFalse();
        assertThatThrownBy(() -> EntityServiceGrpc.newBlockingStub(channel).listSinkBindingStates(
                ListSinkBindingStatesRequest.newBuilder().addBindingIds("nope").build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, refused -> assertThat(refused.getStatus()
                        .getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }

    @Test
    void anEntityOverTheLimitOfTheCoreIsAnEntityErrorOfTheRunAndTheRestIsRecorded() throws Exception {
        ManagedChannel channel = channel(host(HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_GRPC_PORT, "0", GrpcTransport.ENV_SECURITY, "plaintext",
                GrpcTransport.ENV_MAX_MESSAGE_BYTES, Integer.toString(MIB)))));
        registerAndConnect(channel);
        extracted = List.of(page("P1", 10), page("P2", 2 * MIB), page("P3", 10), passCompleted(3));

        String runId = startExtract(channel);
        List<ExtractEvent> frames = follow(channel, runId);

        Run run = run(channel, runId);
        assertThat(run.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(run.getErrors()).isEqualTo(1);
        assertThat(run.getEntityCountsMap()).isEqualTo(Map.of("page", 2L));
        assertThat(frames).extracting(ExtractEvent::getEventCase).containsExactly(ExtractEvent.EventCase.CHANGE,
                ExtractEvent.EventCase.ENTITY_ERROR, ExtractEvent.EventCase.CHANGE,
                ExtractEvent.EventCase.PASS_COMPLETED);
        EntityError error = frames.get(1).getEntityError();
        assertThat(error.getRef()).isEqualTo(pageRef("P2"));
        ErrorInfo info = error.getStatus().getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getReason()).isEqualTo("ENTITY_TOO_LARGE");
        assertThat(info.getMetadataMap()).containsEntry("limit_bytes", Integer.toString(MIB));
        assertThat(Integer.parseInt(info.getMetadataOrThrow("size_bytes"))).isGreaterThan(2 * MIB);
        assertThat(frames.get(3).getPassCompleted().getErrors()).isEqualTo(1);
        assertThat(frames.get(3).getPassCompleted().getEntityCountsMap()).isEqualTo(Map.of("page", 2L));
        assertThat(LedgerServiceGrpc.newBlockingStub(channel).listAssets(ListAssetsRequest.newBuilder()
                .setConnectionId("conn-1").build()).getAssetsList())
                .extracting(asset -> asset.getRef().getNativeId()).containsExactly("P1", "P3");
    }

    @Test
    void sqliteStoresKeepTheCatalogAndTheLedgerAcrossARestart() throws Exception {
        String ledgerUrl = "jdbc:sqlite:" + dir.resolve("ledger.db");
        String catalogUrl = "jdbc:sqlite:" + dir.resolve("catalog.db");
        String runUrl = "jdbc:sqlite:" + dir.resolve("runs.db");
        IntegrationHost first = host(ledgerUrl, catalogUrl, runUrl);
        ManagedChannel firstChannel = channel(first);
        registerAndConnect(firstChannel);
        long taken = recordedAt(firstChannel, "P1");
        firstChannel.shutdownNow();
        first.close();

        ManagedChannel channel = channel(host(ledgerUrl, catalogUrl, runUrl));

        assertThat(CatalogServiceGrpc.newBlockingStub(channel).listConnectors(ListConnectorsRequest
                .getDefaultInstance()).getConnectorsList()).singleElement()
                .satisfies(connector -> assertThat(connector.getConnector().getConnectorId()).isEqualTo("fake"));
        assertThat(CatalogServiceGrpc.newBlockingStub(channel).getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId("conn-1").build()).getConnection().getStoredSecretsList()).isNotEmpty();
        assertThat(LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder()
                .setRef(pageRef("P1")).build()).getAsset().getRowVersion()).isEqualTo(taken);
        assertThat(recordedAt(channel, "P2")).isGreaterThan(taken);
    }

    @Test
    void settingsComeFromTheEnvironment() throws Exception {
        HostSettings settings = HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                GrpcTransport.ENV_AUTH_TOKENS, "accepted-token", GrpcTransport.ENV_CALL_TOKEN, "sent-token",
                GrpcTransport.ENV_TLS_TRUST_FILE, TestAuthority.in(dir).certificate().toString(),
                HostSettings.ENV_LEDGER_JDBC_URL, " jdbc:sqlite:/data/ledger.db ",
                HostSettings.ENV_LEDGER_BATCH_SIZE, " 40 ",
                HostSettings.ENV_RUN_JDBC_URL, "jdbc:sqlite:/data/runs.db",
                HostSettings.ENV_PAYLOAD_JDBC_URL, "jdbc:sqlite:/data/payloads.db"));

        assertThat(settings.port()).isEqualTo(HostSettings.DEFAULT_GRPC_PORT);
        assertThat(settings.ledgerJdbcUrl()).isEqualTo("jdbc:sqlite:/data/ledger.db");
        assertThat(settings.ledgerBatchSize()).isEqualTo(40);
        assertThat(settings.catalogJdbcUrl()).isEmpty();
        assertThat(settings.runJdbcUrl()).isEqualTo("jdbc:sqlite:/data/runs.db");
        assertThat(settings.payloadJdbcUrl()).isEqualTo("jdbc:sqlite:/data/payloads.db");
        assertThat(settings.transport().maxMessageBytes()).isEqualTo(Integer.MAX_VALUE);
        assertThat(settings.toString()).doesNotContain(key, "accepted-token", "sent-token")
                .contains("security=tls", "maxMessageBytes=2147483647");
    }

    @Test
    void theLedgersBatchSizeIsAWholeNumberFromOneOnAndHasADefault() {
        Map<String, String> env = Map.of(HostSettings.ENV_SECRET_KEY, key,
                GrpcTransport.ENV_SECURITY, "plaintext");

        assertThat(HostSettings.from(env).ledgerBatchSize()).isEqualTo(Ledger.DEFAULT_BATCH_SIZE);
        for (String unusable : List.of("many", "1.5", "0", "-3", "9999999999")) {
            Map<String, String> changed = new HashMap<>(env);
            changed.put(HostSettings.ENV_LEDGER_BATCH_SIZE, unusable);
            assertThatThrownBy(() -> HostSettings.from(changed)).as(unusable)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(HostSettings.ENV_LEDGER_BATCH_SIZE);
        }
    }

    @Test
    void theDeliveriesInFlightAreAWholeNumberFromOneOnAndHaveADefault() {
        Map<String, String> env = new HashMap<>(Map.of(HostSettings.ENV_SECRET_KEY, key,
                GrpcTransport.ENV_SECURITY, "plaintext"));

        assertThat(HostSettings.from(env).deliveriesInFlight()).isEqualTo(16);
        env.put(HostSettings.ENV_DELIVERIES_IN_FLIGHT, " 3 ");
        assertThat(HostSettings.from(env).deliveriesInFlight()).isEqualTo(3);
        for (String unusable : List.of("many", "0")) {
            env.put(HostSettings.ENV_DELIVERIES_IN_FLIGHT, unusable);
            assertThatThrownBy(() -> HostSettings.from(env)).as(unusable)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(HostSettings.ENV_DELIVERIES_IN_FLIGHT);
        }
    }

    @Test
    void theRunRetentionIsAWholeNumberOfSecondsFromOneOnAndHasADefault() {
        Map<String, String> env = new HashMap<>(Map.of(HostSettings.ENV_SECRET_KEY, key,
                GrpcTransport.ENV_SECURITY, "plaintext"));

        assertThat(HostSettings.from(env).runRetention()).isEqualTo(java.time.Duration.ofDays(7));
        env.put(HostSettings.ENV_RUN_RETENTION_SECONDS, " 90 ");
        assertThat(HostSettings.from(env).runRetention()).isEqualTo(java.time.Duration.ofSeconds(90));
        for (String unusable : List.of("0", "-1", "a week")) {
            env.put(HostSettings.ENV_RUN_RETENTION_SECONDS, unusable);
            assertThatThrownBy(() -> HostSettings.from(env)).as(unusable)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(HostSettings.ENV_RUN_RETENTION_SECONDS);
        }
    }

    @Test
    void theProcessDoesNotStartWithoutAUsableKeyPortMessageLimitOrTransport() {
        assertThatThrownBy(() -> HostSettings.from(Map.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(HostSettings.ENV_SECRET_KEY);
        assertThatThrownBy(() -> HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_GRPC_PORT, "ninety")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining(HostSettings.ENV_GRPC_PORT);
        assertThatThrownBy(() -> HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_GRPC_PORT, "70000")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("65535");
        assertThatThrownBy(() -> HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                GrpcTransport.ENV_MAX_MESSAGE_BYTES, "0")))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("GRPC_MAX_MESSAGE_BYTES");
        assertThatThrownBy(() -> IntegrationHost.start(new HostSettings(0, "", 1, "", "", 1,
                HostSettings.DEFAULT_RUN_RETENTION, 1, "",
                Base64.getEncoder().encodeToString(new byte[16]), TRANSPORT)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("32 bytes");
        assertThatThrownBy(() -> IntegrationHost.start(HostSettings.from(Map.of(HostSettings.ENV_SECRET_KEY, key,
                HostSettings.ENV_LEDGER_JDBC_URL, "jdbc:sqlite:" + dir.resolve("ledger.db")))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("GRPC_TLS_CERT_FILE");
        assertThat(dir).isEmptyDirectory();
    }
}
