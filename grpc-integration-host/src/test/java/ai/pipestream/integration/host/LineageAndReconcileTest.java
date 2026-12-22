package ai.pipestream.integration.host;

import ai.pipestream.server.GrpcTransport;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.ActionSupport;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.CatalogServiceGrpc;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectorDescriptor;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DescribeRequest;
import ai.pipestream.integration.v1.DescribeResponse;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetLineageRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LineageDirection;
import ai.pipestream.integration.v1.LineageEdge;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ReconcileEntitiesRequest;
import ai.pipestream.integration.v1.ReconcileEntityScopeRequest;
import ai.pipestream.integration.v1.RegisterConnectorRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * GetLineage and the reconcile rpcs of the core process, over its SQLite
 * stores, with a connector and a hook reached over the network.
 */
class LineageAndReconcileTest {

    private static final GrpcTransport TRANSPORT = GrpcTransport.from(Map.of());

    private static final FileDescriptorSet TYPES = FileDescriptorSet.newBuilder()
            .addFile(Duration.getDescriptor().getFile().toProto())
            .addFile(Timestamp.getDescriptor().getFile().toProto()).build();
    private static final Timestamp READ_AT = Timestamp.newBuilder().setSeconds(1_700_000_000L).build();

    @TempDir
    Path dir;

    private final String key = randomKey();
    private volatile List<ExtractEvent> frames = List.of();
    private Server source;
    private IntegrationHost host;
    private ManagedChannel channel;

    /** A connector of spaces and scoped pages, and the POST hook that writes a summary of each page. */
    @BeforeEach
    void start() throws Exception {
        source = TRANSPORT.server(0).addService(new ConnectorServiceGrpc.ConnectorServiceImplBase() {
            @Override
            public void describe(DescribeRequest request, StreamObserver<DescribeResponse> observer) {
                ActionSupport extract = ActionSupport.newBuilder().setAction(Action.ACTION_EXTRACT).build();
                observer.onNext(DescribeResponse.newBuilder().setConnector(ConnectorDescriptor.newBuilder()
                        .setConnectorId("fake").setDisplayName("Fake").setVersion("1")
                        .setSettingsType("google.protobuf.Duration").setSecretsType("google.protobuf.Timestamp")
                        .setTypes(TYPES)
                        .addKinds(EntityKind.newBuilder().setKind("space").setTopLevel(true)
                                .setPayloadType("google.protobuf.Timestamp").addActions(extract))
                        .addKinds(EntityKind.newBuilder().setKind("page").setScoped(true)
                                .setPayloadType("google.protobuf.Timestamp").addActions(extract))).build());
                observer.onCompleted();
            }

            @Override
            public void extract(ExtractRequest request, StreamObserver<ExtractResponse> observer) {
                frames.forEach(frame -> observer.onNext(ExtractResponse.newBuilder().setEvent(frame).build()));
                observer.onCompleted();
            }
        }).addService(new HookServiceGrpc.HookServiceImplBase() {
            @Override
            public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
                observer.onNext(InvokeResponse.newBuilder().setChange(Change.newBuilder().setChangeId("s1")
                        .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(Entity.newBuilder()
                                .setRef(EntityRef.newBuilder().setKind("summary")
                                        .setNativeId(request.getSubject().getRef().getNativeId() + "/summary"))
                                .setPayload(Any.pack(Duration.getDefaultInstance())))).build());
                observer.onNext(InvokeResponse.newBuilder().setCompleted(HookCompleted.newBuilder().setEmitted(1))
                        .build());
                observer.onCompleted();
            }
        }).build().start();
        startHost();
        String endpoint = "localhost:" + source.getPort();
        CatalogServiceGrpc.CatalogServiceBlockingStub catalog = CatalogServiceGrpc.newBlockingStub(channel);
        catalog.registerConnector(RegisterConnectorRequest.newBuilder().setEndpoint(endpoint).build());
        catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-1").setConnectorId("fake").setDisplayName("Fake one")
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.newBuilder().setSeconds(42).build()))).build());
        catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("summarize").setVersion("1").setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId("fake").setEndpoint(endpoint).addKinds("page")
                .addEmits(EntityKind.newBuilder().setKind("summary").setPayloadType("google.protobuf.Duration")))
                .build());
    }

    @AfterEach
    void stop() throws Exception {
        stopHost();
        source.shutdownNow().awaitTermination();
    }

    private void startHost() throws Exception {
        host = IntegrationHost.start(new HostSettings(0, store("ledger"), store("catalog"), store("runs"),
                store("payloads"), key, TRANSPORT));
        channel = TRANSPORT.channel("localhost:" + host.port()).build();
    }

    private void stopHost() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        host.close();
    }

    private String store(String name) {
        return "jdbc:sqlite:" + dir.resolve(name + ".db");
    }

    private static String randomKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return Base64.getEncoder().encodeToString(key);
    }

    private EntityServiceGrpc.EntityServiceBlockingStub entities() {
        return EntityServiceGrpc.newBlockingStub(channel);
    }

    private static EntityRef ref(String kind, String nativeId) {
        return EntityRef.newBuilder().setConnectorId("fake").setConnectionId("conn-1").setKind(kind)
                .setNativeId(nativeId).build();
    }

    private static ExtractEvent change(EntityRef ref, String space) {
        Entity.Builder entity = Entity.newBuilder().setRef(ref).setRevisionId("v1").setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.getDefaultInstance()));
        if (!space.isEmpty()) {
            entity.setScope(ref("space", space));
        }
        return ExtractEvent.newBuilder().setChange(Change.newBuilder().setChangeId(ref.getNativeId())
                .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setSource(ChangeSource.CHANGE_SOURCE_CRAWL)
                .setOccurredAt(READ_AT).setEntity(entity)).build();
    }

    /** Runs one Extract pass over the events to its end and returns the run id. */
    private String extract(ExtractEvent... events) {
        List<ExtractEvent> pass = new ArrayList<>(List.of(events));
        pass.add(ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        frames = pass;
        String run = entities().startExtract(StartExtractRequest.newBuilder().setConnectionId("conn-1").build())
                .getRun().getRunId();
        List<WatchRunResponse> log = new ArrayList<>();
        entities().withDeadlineAfter(30, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(run)
                .build()).forEachRemaining(log::add);
        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        return run;
    }

    private Asset row(String kind, String nativeId) {
        return LedgerServiceGrpc.newBlockingStub(channel).getAsset(GetAssetRequest.newBuilder()
                .setRef(ref(kind, nativeId)).build()).getAsset();
    }

    private List<LineageEdge> lineage(EntityRevision start, LineageDirection direction) {
        return entities().getLineage(GetLineageRequest.newBuilder().setRevision(start).setDirection(direction)
                .build()).getEdgesList();
    }

    @Test
    void theOutputOfAHookIsReachedFromItsSourceAndBack() {
        extract(change(ref("space", "S1"), ""), change(ref("page", "P1"), "S1"));
        Asset summary = row("summary", "P1/summary");
        EntityRevision page = EntityRevision.newBuilder().setRef(ref("page", "P1")).setRevisionId("v1").build();
        EntityRevision derived = EntityRevision.newBuilder().setRef(ref("summary", "P1/summary"))
                .setRevisionId(summary.getRevisionId()).build();
        LineageEdge edge = LineageEdge.newBuilder().setDerived(derived).setSource(page)
                .setVia(summary.getLineage()).build();

        assertThat(lineage(page, LineageDirection.LINEAGE_DIRECTION_DOWNSTREAM)).containsExactly(edge);
        assertThat(lineage(derived, LineageDirection.LINEAGE_DIRECTION_UPSTREAM)).containsExactly(edge);
        assertThat(lineage(page, LineageDirection.LINEAGE_DIRECTION_UPSTREAM)).isEmpty();
        assertThat(edge.getVia().getProducerId()).isEqualTo("summarize");
        StatusRuntimeException unknown = assertThrows(StatusRuntimeException.class,
                () -> lineage(page.toBuilder().setRevisionId("v9").build(),
                        LineageDirection.LINEAGE_DIRECTION_UPSTREAM));
        assertThat(unknown.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void aRunOfAnEarlierProcessIsReconciledByItsId() throws Exception {
        extract(change(ref("space", "S1"), ""), change(ref("space", "S2"), ""), change(ref("page", "P1"), "S1"),
                change(ref("page", "P2"), "S1"), change(ref("page", "P9"), "S2"));
        String run = extract(change(ref("space", "S1"), ""), change(ref("page", "P1"), "S1"),
                ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                        .setScope(ref("space", "S1")).addEnumeratedKinds("page")).build(),
                ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                        .addEnumeratedKinds("space")).build());
        stopHost();
        startHost();

        assertThat(entities().reconcileEntityScope(ReconcileEntityScopeRequest.newBuilder()
                .setConnectionId("conn-1").setRunId(run).setScope(ref("space", "S1")).build()).getDeleted())
                .as("P2 and its summary").isEqualTo(2);
        assertThat(List.of(row("page", "P2"), row("summary", "P2/summary"))).allSatisfy(row -> {
            assertThat(row.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
            assertThat(row.getRunId()).isEqualTo(run);
        });
        assertThat(row("page", "P9").hasDeletedAt()).isFalse();
        StatusRuntimeException unlisted = assertThrows(StatusRuntimeException.class,
                () -> entities().reconcileEntityScope(ReconcileEntityScopeRequest.newBuilder()
                        .setConnectionId("conn-1").setRunId(run).setScope(ref("space", "S2")).build()));
        assertThat(unlisted.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);

        assertThat(entities().reconcileEntities(ReconcileEntitiesRequest.newBuilder().setConnectionId("conn-1")
                .setRunId(run).build()).getDeleted()).as("S2, P9 and its summary").isEqualTo(3);
        assertThat(row("space", "S2").hasDeletedAt()).isTrue();
        assertThat(row("page", "P9").hasDeletedAt()).isTrue();
        assertThat(row("space", "S1").hasDeletedAt()).isFalse();
        assertThat(row("page", "P1").hasDeletedAt()).isFalse();
        assertThat(row("summary", "P1/summary").hasDeletedAt()).isFalse();
    }
}
