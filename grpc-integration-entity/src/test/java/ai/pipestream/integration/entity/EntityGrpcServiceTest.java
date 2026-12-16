package ai.pipestream.integration.entity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.pipestream.integration.catalog.AesGcmSeal;
import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.catalog.LedgerPositions;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionDescriptor;
import ai.pipestream.integration.v1.ActionScope;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionStatus;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.DiscoverEntitiesRequest;
import ai.pipestream.integration.v1.DiscoverEntitiesResponse;
import ai.pipestream.integration.v1.DiscoverRequest;
import ai.pipestream.integration.v1.DiscoverResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.FetchCompleted;
import ai.pipestream.integration.v1.FetchEntityRequest;
import ai.pipestream.integration.v1.FetchEntityResponse;
import ai.pipestream.integration.v1.FetchFrame;
import ai.pipestream.integration.v1.FetchRequest;
import ai.pipestream.integration.v1.FetchResponse;
import ai.pipestream.integration.v1.GetConnectionRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.HookVeto;
import ai.pipestream.integration.v1.InlineConnection;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.KindRef;
import ai.pipestream.integration.v1.ListActionsRequest;
import ai.pipestream.integration.v1.ProbeConnectionRequest;
import ai.pipestream.integration.v1.ProbeRequest;
import ai.pipestream.integration.v1.ProbeResponse;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** EntityService over a real catalog, a fake connector and a fake hook endpoint, all in process. */
class EntityGrpcServiceTest {

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final Timestamp SECRET = Timestamp.newBuilder().setSeconds(4242).build();

    private final String suffix = InProcessServerBuilder.generateName();
    private final String connectorName = "connector-" + suffix;
    private final String hooksName = "hooks-" + suffix;
    private final List<Object> connectorCalls = new CopyOnWriteArrayList<>();
    private final List<InvokeRequest> hookCalls = new CopyOnWriteArrayList<>();
    private final AtomicLong positions = new AtomicLong();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private volatile ProbeResponse probeAnswer = ProbeResponse.newBuilder().setOk(true).setIdentity("bot").build();
    private Server connector;
    private Server hookServer;
    private Server server;
    private ManagedChannel channel;
    private Catalog catalog;
    private EntityGrpcService service;
    private EntityServiceGrpc.EntityServiceBlockingStub stub;

    @BeforeEach
    void start() throws Exception {
        connector = InProcessServerBuilder.forName(connectorName).executor(executor)
                .addService(new FakeConnector()).build().start();
        hookServer = InProcessServerBuilder.forName(hooksName).executor(executor)
                .addService(new FakeHooks()).build().start();
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        catalog = Catalog.builder().seal(AesGcmSeal.fromBase64(Base64.getEncoder().encodeToString(key)))
                .ledger(new LedgerPositions() {
                    @Override
                    public long take() {
                        return positions.incrementAndGet();
                    }

                    @Override
                    public void refreshAccess(String connectionId) {
                    }
                })
                .endpoints(target -> InProcessChannelBuilder.forName(target).build()).build();
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(connectorName).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("One")
                .setSettings(Any.pack(Duration.newBuilder().setSeconds(30).build()))
                .setSecrets(Any.pack(SECRET))).build());
        service = new EntityGrpcService(catalog, target -> InProcessChannelBuilder.forName(target).build(),
                java.time.Duration.ofMillis(300));
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).executor(executor)
                .addService(ServerInterceptors.intercept(service, new HookChain())).build().start();
        channel = InProcessChannelBuilder.forName(name).build();
        stub = EntityServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void stop() {
        channel.shutdownNow();
        server.shutdownNow();
        service.close();
        catalog.close();
        hookServer.shutdownNow();
        connector.shutdownNow();
        executor.shutdownNow();
    }

    /** Describes kinds space (discover) and page (fetch with Duration options). */
    private final class FakeConnector extends ConnectorServiceGrpc.ConnectorServiceImplBase {

        @Override
        public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
            observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                    .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                    .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                    .setTypes(TYPES)
                    .addKinds(EntityKind.newBuilder().setKind("space").setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_DISCOVER)))
                    .addKinds(EntityKind.newBuilder().setKind("page").setPayloadType("google.protobuf.Timestamp")
                            .addActions(ActionSupport.newBuilder().setAction(Action.ACTION_FETCH)
                                    .setOptionsType("google.protobuf.Duration"))))
                    .build());
            observer.onCompleted();
        }

        @Override
        public void probe(ProbeRequest request, StreamObserver<ProbeResponse> observer) {
            connectorCalls.add(request);
            observer.onNext(probeAnswer);
            observer.onCompleted();
        }

        @Override
        public void discover(DiscoverRequest request, StreamObserver<DiscoverResponse> observer) {
            connectorCalls.add(request);
            for (String id : List.of("S1", "S2")) {
                observer.onNext(DiscoverResponse.newBuilder().setEntity(Entity.newBuilder()
                        .setRef(ref("space", id))).build());
            }
            observer.onCompleted();
        }

        @Override
        public void fetch(FetchRequest request, StreamObserver<FetchResponse> observer) {
            connectorCalls.add(request);
            observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder()
                    .setEntity(Entity.newBuilder().setRef(request.getRef()))).build());
            observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder()
                    .setContentChunk(ByteString.copyFromUtf8("hello"))).build());
            observer.onNext(FetchResponse.newBuilder().setFrame(FetchFrame.newBuilder()
                    .setCompleted(FetchCompleted.newBuilder().setContentBytes(5))).build());
            observer.onCompleted();
        }
    }

    /** Answers by hook id: "veto" vetoes, "broken" fails, "slow" never answers, any other completes. */
    private final class FakeHooks extends HookServiceGrpc.HookServiceImplBase {

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            hookCalls.add(request);
            switch (request.getHookId()) {
                case "veto" -> {
                    observer.onNext(InvokeResponse.newBuilder()
                            .setVeto(HookVeto.newBuilder().setReason("not on Sundays")).build());
                    observer.onCompleted();
                }
                case "broken" -> observer.onError(Status.INTERNAL.withDescription("parser crashed")
                        .asRuntimeException());
                case "slow" -> {
                    // never answers; the core's deadline ends the call
                }
                default -> {
                    observer.onNext(InvokeResponse.newBuilder()
                            .setCompleted(HookCompleted.getDefaultInstance()).build());
                    observer.onCompleted();
                }
            }
        }
    }

    private static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1").setKind(kind)
                .setNativeId(nativeId).build();
    }

    private void hook(String id, Action action, int order, HookFailurePolicy policy, String... kinds) {
        catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId(id).setAction(action).setPhase(HookPhase.HOOK_PHASE_PRE).setConnectorId("fake")
                .setEndpoint(hooksName).setOrder(order).setFailurePolicy(policy).addAllKinds(List.of(kinds)))
                .build());
    }

    private static FetchEntityRequest fetchPage() {
        return FetchEntityRequest.newBuilder().setRef(ref("page", "P1")).setIncludeContent(true)
                .setOptions(Any.pack(Duration.newBuilder().setSeconds(1).build())).build();
    }

    /** Reads a stream into a list, keeping what arrived before a failure. */
    private static <T> List<T> drain(Iterator<T> frames, List<StatusRuntimeException> failure) {
        List<T> read = new ArrayList<>();
        try {
            frames.forEachRemaining(read::add);
        } catch (StatusRuntimeException e) {
            failure.add(e);
        }
        return read;
    }

    private static ErrorInfo errorInfo(StatusRuntimeException e) throws Exception {
        for (Any detail : StatusProto.fromThrowable(e).getDetailsList()) {
            if (detail.is(ErrorInfo.class)) {
                return detail.unpack(ErrorInfo.class);
            }
        }
        throw new AssertionError("no ErrorInfo on " + e);
    }

    @Test
    void probingASavedConnectionSendsItsStoredSecretsAndRecordsTheResult() {
        assertThat(stub.probeConnection(ProbeConnectionRequest.newBuilder().setConnectionId("conn-1")
                .setLimit(3).build()).getResult().getIdentity()).isEqualTo("bot");

        ProbeRequest sent = (ProbeRequest) connectorCalls.getFirst();
        assertThat(sent.getConnection().getConnectionId()).isEqualTo("conn-1");
        assertThat(sent.getConnection().getSecrets()).isEqualTo(Any.pack(SECRET));
        assertThat(sent.getLimit()).isEqualTo(3);
        assertThat(connection().getStatus()).isEqualTo(ConnectionStatus.CONNECTION_STATUS_READY);

        probeAnswer = ProbeResponse.newBuilder().setOk(false).setErrorMessage("token expired").build();
        assertThat(stub.probeConnection(ProbeConnectionRequest.newBuilder().setConnectionId("conn-1").build())
                .getResult().getOk()).isFalse();
        assertThat(connection().getStatus()).isEqualTo(ConnectionStatus.CONNECTION_STATUS_ERROR);
        assertThat(connection().getLastError()).isEqualTo("token expired");
    }

    private Connection connection() {
        return catalog.getConnection(GetConnectionRequest.newBuilder().setConnectionId("conn-1").build())
                .getConnection();
    }

    @Test
    void anInlineProbeReachesTheConnectorAndStoresNothing() {
        Timestamp inlineSecret = Timestamp.newBuilder().setSeconds(7).build();
        stub.probeConnection(ProbeConnectionRequest.newBuilder().setInline(InlineConnection.newBuilder()
                .setConnectorId("fake").setSecrets(Any.pack(inlineSecret))).build());

        ProbeRequest sent = (ProbeRequest) connectorCalls.getFirst();
        assertThat(sent.getConnection().getConnectionId()).isEmpty();
        assertThat(sent.getConnection().getSecrets()).isEqualTo(Any.pack(inlineSecret));
        assertThat(connection().getStatus()).isNotEqualTo(ConnectionStatus.CONNECTION_STATUS_READY);
    }

    @Test
    void discoverRunsThePreHooksThenStreamsTheConnectorsContainers() throws Exception {
        hook("audit", Action.ACTION_DISCOVER, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);
        DiscoverEntitiesRequest request = DiscoverEntitiesRequest.newBuilder().setConnectionId("conn-1")
                .addKinds("space").setLimit(10).build();

        List<DiscoverEntitiesResponse> frames = new ArrayList<>();
        stub.discoverEntities(request).forEachRemaining(frames::add);

        assertThat(frames.getFirst().getHook()).isEqualTo(HookOutcome.newBuilder().setHookId("audit")
                .setPhase(HookPhase.HOOK_PHASE_PRE).setResult(HookResult.HOOK_RESULT_COMPLETED).build());
        assertThat(frames.subList(1, frames.size())).extracting(frame -> frame.getEntity().getRef().getNativeId())
                .containsExactly("S1", "S2");
        InvokeRequest invoked = hookCalls.getFirst();
        assertThat(invoked.getAction()).isEqualTo(Action.ACTION_DISCOVER);
        assertThat(invoked.getConnectorId()).isEqualTo("fake");
        assertThat(invoked.getConnectionId()).isEqualTo("conn-1");
        assertThat(invoked.getChainToken()).isNotEmpty();
        assertThat(invoked.getActionRequest().unpack(DiscoverEntitiesRequest.class)).isEqualTo(request);
        assertThat(invoked.toByteString().toStringUtf8()).doesNotContain(SECRET.toByteString().toStringUtf8());
        DiscoverRequest sent = (DiscoverRequest) connectorCalls.getFirst();
        assertThat(sent.getConnection().getSecrets()).isEqualTo(Any.pack(SECRET));
        assertThat(sent.getKindsList()).containsExactly("space");
        assertThat(sent.getLimit()).isEqualTo(10);
    }

    @Test
    void fetchStreamsTheConnectorsFramesWithItsOptions() {
        List<FetchEntityResponse> frames = new ArrayList<>();
        stub.fetchEntity(fetchPage()).forEachRemaining(frames::add);

        assertThat(frames).extracting(frame -> frame.getFrame().getFrameCase())
                .containsExactly(FetchFrame.FrameCase.ENTITY, FetchFrame.FrameCase.CONTENT_CHUNK,
                        FetchFrame.FrameCase.COMPLETED);
        FetchRequest sent = (FetchRequest) connectorCalls.getFirst();
        assertThat(sent.getRef()).isEqualTo(ref("page", "P1"));
        assertThat(sent.getIncludeContent()).isTrue();
        assertThat(sent.getOptions()).isEqualTo(fetchPage().getOptions());
    }

    @Test
    void aVetoStopsTheActionBeforeTheConnectorIsCalled() throws Exception {
        hook("veto", Action.ACTION_FETCH, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE);
        List<StatusRuntimeException> failure = new ArrayList<>();

        List<FetchEntityResponse> frames = drain(stub.fetchEntity(fetchPage()), failure);

        assertThat(frames).singleElement().satisfies(frame -> {
            assertThat(frame.getHook().getResult()).isEqualTo(HookResult.HOOK_RESULT_VETOED);
            assertThat(frame.getHook().getErrorMessage()).isEqualTo("not on Sundays");
        });
        assertThat(failure).singleElement().satisfies(e ->
                assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION));
        assertThat(errorInfo(failure.getFirst()).getReason()).isEqualTo("HOOK_VETOED");
        assertThat(errorInfo(failure.getFirst()).getMetadataMap()).containsEntry("hook_id", "veto");
        assertThat(connectorCalls).isEmpty();
    }

    @Test
    void aFailedHookStopsTheActionUnlessItsPolicyIsContinue() throws Exception {
        hook("broken", Action.ACTION_FETCH, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE);
        List<FetchEntityResponse> frames = new ArrayList<>();
        stub.fetchEntity(fetchPage()).forEachRemaining(frames::add);
        assertThat(frames.getFirst().getHook().getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(frames.getFirst().getHook().getErrorMessage()).contains("parser crashed");
        assertThat(frames).hasSize(4);

        hook("slow", Action.ACTION_FETCH, 1, HookFailurePolicy.HOOK_FAILURE_POLICY_UNSPECIFIED);
        connectorCalls.clear();
        List<StatusRuntimeException> failure = new ArrayList<>();
        List<FetchEntityResponse> stopped = drain(stub.fetchEntity(fetchPage()), failure);

        assertThat(stopped).extracting(frame -> frame.getHook().getResult())
                .containsExactly(HookResult.HOOK_RESULT_FAILED, HookResult.HOOK_RESULT_TIMED_OUT);
        assertThat(errorInfo(failure.getFirst()).getReason()).isEqualTo("HOOK_FAILED");
        assertThat(errorInfo(failure.getFirst()).getMetadataMap()).containsEntry("hook_id", "slow");
        assertThat(connectorCalls).isEmpty();
    }

    @Test
    void hooksRunInOrderAndOnlyOnTheirKinds() {
        hook("second", Action.ACTION_FETCH, 2, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);
        hook("first", Action.ACTION_FETCH, 1, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION, "page");
        hook("spaces-only", Action.ACTION_FETCH, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION, "space");
        hook("on-discover", Action.ACTION_DISCOVER, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);

        stub.fetchEntity(fetchPage()).forEachRemaining(frame -> { });

        assertThat(hookCalls).extracting(InvokeRequest::getHookId).containsExactly("first", "second");
    }

    @Test
    void aFetchOfAnotherConnectorsEntityIsRefused() {
        FetchEntityRequest request = FetchEntityRequest.newBuilder()
                .setRef(ref("page", "P1").toBuilder().setConnectorId("other")).build();

        assertThatThrownBy(() -> stub.fetchEntity(request).forEachRemaining(frame -> { }))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
        assertThat(connectorCalls).isEmpty();
    }

    @Test
    void anActionAHookCallsIsRefused() throws Exception {
        Metadata chain = new Metadata();
        chain.put(HookChain.HEADER, "token-1");
        EntityServiceGrpc.EntityServiceBlockingStub fromHook =
                stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain));

        assertThatThrownBy(() -> fromHook.probeConnection(ProbeConnectionRequest.newBuilder()
                .setConnectionId("conn-1").build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    try {
                        assertThat(errorInfo(e).getReason()).isEqualTo("HOOK_REENTRANT");
                    } catch (Exception unpack) {
                        throw new AssertionError(unpack);
                    }
                });
        assertThat(connectorCalls).isEmpty();
        assertThat(fromHook.listActions(ListActionsRequest.newBuilder()
                .setKind(KindRef.newBuilder().setConnectorId("fake").setKind("page")).build()).getActionsCount())
                .isEqualTo(2);
    }

    @Test
    void listActionsNamesTheServedActionsOfAKindWithTheirHooks() {
        hook("audit", Action.ACTION_FETCH, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION, "page");
        hook("spaces-only", Action.ACTION_FETCH, 0, HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION, "space");

        List<ActionDescriptor> actions = stub.listActions(ListActionsRequest.newBuilder()
                .setRef(ref("page", "P1")).build()).getActionsList();

        assertThat(actions).containsExactly(
                ActionDescriptor.newBuilder().setAction(Action.ACTION_PROBE)
                        .setScope(ActionScope.ACTION_SCOPE_CONNECTION)
                        .setRpc("ai.pipestream.integration.v1.EntityService.ProbeConnection").build(),
                ActionDescriptor.newBuilder().setAction(Action.ACTION_FETCH)
                        .setScope(ActionScope.ACTION_SCOPE_ENTITY)
                        .setRpc("ai.pipestream.integration.v1.EntityService.FetchEntity")
                        .setOptionsType("google.protobuf.Duration").setHookable(true).addHookIds("audit").build());
        assertThat(stub.listActions(ListActionsRequest.newBuilder().setKind(KindRef.newBuilder()
                .setConnectorId("fake").setKind("space")).build()).getActionsList())
                .extracting(ActionDescriptor::getAction)
                .containsExactly(Action.ACTION_PROBE, Action.ACTION_DISCOVER);
        assertThatThrownBy(() -> stub.listActions(ListActionsRequest.newBuilder().setKind(KindRef.newBuilder()
                .setConnectorId("fake").setKind("blog")).build()))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND));
    }
}
