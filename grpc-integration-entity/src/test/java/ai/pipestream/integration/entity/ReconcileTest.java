package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.AclCompleteness;
import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.CreateConnectionRequest;
import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.EntityServiceGrpc;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.HookVeto;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.Lineage;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutSinkBindingRequest;
import ai.pipestream.integration.v1.ReconcileEntitiesRequest;
import ai.pipestream.integration.v1.ReconcileEntitiesResponse;
import ai.pipestream.integration.v1.ReconcileEntityScopeRequest;
import ai.pipestream.integration.v1.ReconcileEntityScopeResponse;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.RegisterSinkRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SinkBinding;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.TakePositionRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

/** ReconcileEntities and ReconcileEntityScope after Extract and watch passes, over a real catalog and ledger. */
class ReconcileTest {

    /** Answers by hook id: "veto" vetoes, "broken" fails, any other completes. */
    private static final class Hooks extends HookServiceGrpc.HookServiceImplBase {

        private final List<InvokeRequest> calls = new CopyOnWriteArrayList<>();

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            calls.add(request);
            switch (request.getHookId()) {
                case "veto" -> observer.onNext(InvokeResponse.newBuilder()
                        .setVeto(HookVeto.newBuilder().setReason("not on Sundays")).build());
                case "broken" -> {
                    observer.onError(Status.INTERNAL.withDescription("crashed").asRuntimeException());
                    return;
                }
                default -> observer.onNext(InvokeResponse.newBuilder()
                        .setCompleted(HookCompleted.getDefaultInstance()).build());
            }
            observer.onCompleted();
        }
    }

    private final WritingConnector connector = new WritingConnector();
    private final Hooks hooks = new Hooks();
    private final SinkDeliveryTest.FakeSink sink = new SinkDeliveryTest.FakeSink();
    private final String endpoint = InProcessServerBuilder.generateName();
    private CoreFixture core;
    private Server endpointServer;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        endpointServer = InProcessServerBuilder.forName(endpoint).addService(hooks).addService(sink).build().start();
    }

    @AfterEach
    void stop() {
        core.close();
        endpointServer.shutdownNow();
    }

    private static ExtractEvent change(Entity entity) {
        return ExtractEvent.newBuilder().setChange(upsert(entity.getRef().getNativeId(), entity)).build();
    }

    private static Entity connectionLevel(String kind, String nativeId) {
        return Entity.newBuilder().setRef(ref(kind, nativeId)).setRevisionId("r1").setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.getDefaultInstance())).build();
    }

    private static Entity pageIn(String space, String nativeId) {
        return page(nativeId, "v1", 1).toBuilder().setScope(ref("space", space)).clearParents().build();
    }

    /** A marker of a space's sweep, or of the connection-level sweep when {@code space} is null. */
    private static ExtractEvent marker(String space, String... kinds) {
        ScopeCompleted.Builder marker = ScopeCompleted.newBuilder().addAllEnumeratedKinds(Arrays.asList(kinds))
                .setStartedAt(READ_AT);
        if (space != null) {
            marker.setScope(ref("space", space));
        }
        return ExtractEvent.newBuilder().setScopeCompleted(marker).build();
    }

    private static ExtractEvent passCompleted() {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                .addCursors(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor("c1"))).build();
    }

    /** Runs one Extract pass over the frames to its end and returns the run id. */
    private String extract(boolean reconcile, ExtractEvent... frames) {
        connector.extractFrames = List.of(frames);
        String runId = core.stub.startExtract(StartExtractRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).setReconcile(reconcile).build()).getRun().getRunId();
        ended(runId);
        return runId;
    }

    /** Waits for a run's terminal frame. */
    private RunState ended(String runId) {
        WatchRunResponse[] last = new WatchRunResponse[1];
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(frame -> last[0] = frame);
        return last[0].getCompleted().getState();
    }

    private Asset row(String kind, String nativeId) {
        return row(ref(kind, nativeId));
    }

    private Asset row(EntityRef ref) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref).build()).getAsset();
    }

    /** The summary a hook {@code summarize} derives from a page. */
    private static EntityRef summary(String page) {
        return ref("summary", page + "/summary").toBuilder().setConnectorId("summarize").build();
    }

    private boolean deleted(String kind, String nativeId) {
        return row(kind, nativeId).hasDeletedAt();
    }

    private static ReconcileEntityScopeRequest scoped(String runId, String space, String... kinds) {
        return ReconcileEntityScopeRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION).setRunId(runId)
                .setScope(ref("space", space)).addAllKinds(Arrays.asList(kinds)).build();
    }

    private static ReconcileEntitiesRequest whole(String runId, String... kinds) {
        return ReconcileEntitiesRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION).setRunId(runId)
                .addAllKinds(Arrays.asList(kinds)).build();
    }

    private static StatusRuntimeException refused(Status.Code code, Executable call) {
        StatusRuntimeException failure = assertThrows(StatusRuntimeException.class, call);
        assertThat(failure.getStatus().getCode()).as(failure.toString()).isEqualTo(code);
        return failure;
    }

    private static String reason(StatusRuntimeException failure) throws InvalidProtocolBufferException {
        return StatusProto.fromThrowable(failure).getDetails(0).unpack(ErrorInfo.class).getReason();
    }

    /** Spaces S1 (pages P1 and P2) and S2 (page P9), and group G1, as a pass that listed nothing in full saw them. */
    private void recordEverything() {
        extract(false, change(connectionLevel("space", "S1")), change(connectionLevel("space", "S2")),
                change(connectionLevel("group", "G1")), change(pageIn("S1", "P1")), change(pageIn("S1", "P2")),
                change(pageIn("S2", "P9")), passCompleted());
    }

    /** Records a summary derived from a page, as a hook's output. */
    private void recordSummary(String page) {
        core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(Asset.newBuilder()
                .setRef(summary(page)).setRevisionId("d1").setRunId("run-seed")
                .setLineage(Lineage.newBuilder().setProducerId("summarize").setDepth(1).addDerivedFrom(EntityRevision
                        .newBuilder().setRef(ref("page", page)).setRevisionId("v1")))).build());
    }

    @Test
    void aScopeIsReconciledAfterTheRunThatListedItInFull() {
        recordEverything();
        recordSummary("P2");
        String run = extract(false, change(pageIn("S1", "P1")), marker("S1", "page"), passCompleted());
        assertThat(deleted("page", "P2")).isFalse();

        ReconcileEntityScopeResponse response = core.stub.reconcileEntityScope(scoped(run, "S1"));

        assertThat(response).isEqualTo(ReconcileEntityScopeResponse.newBuilder().setDeleted(2).build());
        assertThat(deleted("page", "P2")).isTrue();
        assertThat(row("page", "P2").getRunId()).isEqualTo(run);
        assertThat(row("page", "P2").getObservedAt()).isEqualTo(READ_AT);
        assertThat(row(summary("P2")).hasDeletedAt()).isTrue();
        assertThat(row(summary("P2")).getRunId()).isEqualTo(run);
        assertThat(deleted("page", "P1")).isFalse();
        assertThat(deleted("page", "P9")).isFalse();
        assertThat(deleted("space", "S2")).isFalse();
        assertThat(core.stub.reconcileEntityScope(scoped(run, "S1", "page")).getDeleted()).isZero();
        assertThat(core.stub.getRun(GetRunRequest.newBuilder().setRunId(run).build()).getRun().getReconciled())
                .isZero();
    }

    @Test
    void theConnectionLevelIsReconciledWithoutTouchingRowsOfAScopeThatRemains() {
        recordEverything();
        String run = extract(false, change(connectionLevel("space", "S1")), marker(null, "space", "group"),
                passCompleted());

        ReconcileEntitiesResponse response = core.stub.reconcileEntities(whole(run));

        assertThat(response).isEqualTo(ReconcileEntitiesResponse.newBuilder().setDeleted(3).build());
        assertThat(deleted("space", "S2")).isTrue();
        assertThat(deleted("page", "P9")).as("recorded under the space that is gone").isTrue();
        assertThat(deleted("group", "G1")).isTrue();
        assertThat(List.of(row("space", "S2"), row("page", "P9"), row("group", "G1"))).extracting(Asset::getRunId)
                .containsOnly(run);
        assertThat(deleted("space", "S1")).isFalse();
        assertThat(deleted("page", "P1")).isFalse();
        assertThat(deleted("page", "P2")).isFalse();
    }

    @Test
    void onlyTheAskedKindsTheSweepListedInFullAreReconciled() {
        recordEverything();
        String run = extract(false, change(connectionLevel("space", "S1")), marker(null, "space", "group"),
                passCompleted());

        assertThat(core.stub.reconcileEntities(whole(run, "group", "page", "blog")).getDeleted()).isEqualTo(1);

        assertThat(deleted("group", "G1")).isTrue();
        assertThat(deleted("space", "S2")).isFalse();
        assertThat(deleted("page", "P2")).isFalse();
    }

    @Test
    void aRowAnyRunSawSinceThePassBeganSurvives() {
        recordEverything();
        String run = extract(false, change(pageIn("S1", "P1")), marker("S1", "page"), passCompleted());
        extract(false, change(pageIn("S1", "P2")), passCompleted());

        assertThat(core.stub.reconcileEntityScope(scoped(run, "S1")).getDeleted()).isZero();

        assertThat(deleted("page", "P2")).isFalse();
    }

    @Test
    void aSweepThatListedNoneOfTheKindsInFullIsRefused() {
        recordEverything();
        String incremental = extract(false, change(pageIn("S1", "P1")), marker("S1"), marker(null),
                passCompleted());
        String scopeOnly = extract(false, change(pageIn("S1", "P1")), marker("S1", "page"), passCompleted());
        String misplaced = extract(false, change(pageIn("S1", "P1")), marker("S1", "space"), marker(null, "page"),
                passCompleted());

        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntities(whole(incremental)));
        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntityScope(scoped(incremental, "S1")));
        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntities(whole(scopeOnly)));
        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntities(whole(scopeOnly, "page")));
        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntityScope(scoped(scopeOnly, "S2")));
        assertThat(refused(Status.Code.FAILED_PRECONDITION,
                () -> core.stub.reconcileEntityScope(scoped(scopeOnly, "S1", "space", "group"))))
                .hasMessageContaining("space, group");
        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntities(whole(misplaced)));
        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntityScope(scoped(misplaced, "S1")));

        for (String page : List.of("P1", "P2", "P9")) {
            assertThat(deleted("page", page)).isFalse();
        }
        assertThat(deleted("space", "S2")).isFalse();
    }

    @Test
    void aRequestThatNamesNoPassOrScopeOfTheConnectionIsRefused() {
        core.catalog.createConnection(CreateConnectionRequest.newBuilder().setConnection(Connection.newBuilder()
                .setConnectionId("conn-2").setConnectorId("fake").setDisplayName("Two")
                .setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
        String run = extract(false, marker("S1", "page"), marker(null, "space"), passCompleted());

        refused(Status.Code.NOT_FOUND, () -> core.stub.reconcileEntities(whole("run-missing")));
        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntities(whole("")));
        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntities(whole(run).toBuilder()
                .clearConnectionId().build()));
        refused(Status.Code.NOT_FOUND, () -> core.stub.reconcileEntities(whole(run).toBuilder()
                .setConnectionId("conn-3").build()));
        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntities(whole(run).toBuilder()
                .setConnectionId("conn-2").build()));
        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntityScope(scoped(run, "S1").toBuilder()
                .clearScope().build()));
        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntityScope(scoped(run, "")));
        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntityScope(scoped(run, "S1").toBuilder()
                .setScope(ref("space", "S1").toBuilder().setConnectorId("other")).build()));
    }

    @Test
    void eachPassOfAWatchRunIsReconciledByItsOwnId() throws Exception {
        recordEverything();
        connector.watchScripts.add(new WritingConnector.WatchScript(Arrays.asList(change(pageIn("S1", "P1")),
                marker("S1", "page"), passCompleted(), change(pageIn("S1", "P3")), passCompleted(), null), null));
        String run = core.stub.startWatch(StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun().getRunId();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (run(run).getPasses() < 2 && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }

        refused(Status.Code.INVALID_ARGUMENT, () -> core.stub.reconcileEntityScope(scoped(run, "S1")));
        refused(Status.Code.FAILED_PRECONDITION,
                () -> core.stub.reconcileEntityScope(scoped(run + "-pass-2", "S1")));
        refused(Status.Code.NOT_FOUND, () -> core.stub.reconcileEntityScope(scoped(run + "-pass-9", "S1")));
        assertThat(core.stub.reconcileEntityScope(scoped(run + "-pass-1", "S1")).getDeleted()).isEqualTo(1);

        assertThat(row("page", "P2").getRunId()).isEqualTo(run + "-pass-1");
        assertThat(deleted("page", "P2")).isTrue();
        assertThat(deleted("page", "P1")).isFalse();
        assertThat(deleted("page", "P3")).isFalse();
        assertThat(run(run).getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
        core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(run).build());
    }

    private Run run(String runId) {
        return core.stub.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    @Test
    void theMarkersOfAnInterruptedPassAreDroppedWhenItBeginsAgain() {
        recordEverything();
        core.runs.put(Run.newBuilder().setRunId("run-left").setConnectionId(CoreFixture.CONNECTION)
                .setKind(RunKind.RUN_KIND_EXTRACT).setState(RunState.RUN_STATE_RUNNING).setStartedAt(READ_AT)
                .setRequest(StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)).build());
        core.runs.beginPass("run-left", "run-left", CoreFixture.CONNECTION, 1);
        core.runs.addMarker("run-left", new RunStore.Marker(marker("S1", "page").getScopeCompleted(), 1));
        connector.extractFrames = List.of(change(pageIn("S1", "P1")));
        connector.extractFailure = Status.INTERNAL;

        core.service.resumeRuns();
        assertThat(ended("run-left")).isEqualTo(RunState.RUN_STATE_FAILED);

        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntityScope(scoped("run-left", "S1")));
        assertThat(deleted("page", "P2")).isFalse();
    }

    @Test
    void aRunThatHasBegunNoPassIsRefused() {
        core.runs.put(Run.newBuilder().setRunId("run-new").setConnectionId(CoreFixture.CONNECTION)
                .setKind(RunKind.RUN_KIND_EXTRACT).setState(RunState.RUN_STATE_RUNNING).build());

        refused(Status.Code.FAILED_PRECONDITION, () -> core.stub.reconcileEntities(whole("run-new")));
    }

    private void hook(String id, Consumer<HookRegistration.Builder> settings) {
        HookRegistration.Builder hook = HookRegistration.newBuilder().setHookId(id).setVersion("1")
                .setAction(Action.ACTION_RECONCILE).setPhase(HookPhase.HOOK_PHASE_PRE).setConnectorId("fake")
                .setEndpoint(endpoint);
        settings.accept(hook);
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook).build());
    }

    @Test
    void thePreHooksOfTheReconciledKindsRunFirstAndAVetoDeletesNothing() throws Exception {
        recordEverything();
        String run = extract(false, change(pageIn("S1", "P1")), marker("S1", "page"), marker(null, "space"),
                passCompleted());
        hook("broken", hook -> hook.setOrder(1).setFailurePolicy(HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE));
        hook("veto", hook -> hook.setOrder(2).addKinds("page"));

        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> core.stub.reconcileEntityScope(scoped(run, "S1"))))).isEqualTo("HOOK_VETOED");
        assertThat(deleted("page", "P2")).isFalse();
        assertThat(hooks.calls).extracting(InvokeRequest::getHookId).containsExactly("broken", "veto");
        InvokeRequest call = hooks.calls.getLast();
        assertThat(call.getAction()).isEqualTo(Action.ACTION_RECONCILE);
        assertThat(call.getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
        assertThat(call.getActionRequest().unpack(ReconcileEntityScopeRequest.class)).isEqualTo(scoped(run, "S1"));

        ReconcileEntitiesResponse spaces = core.stub.reconcileEntities(whole(run));

        assertThat(spaces.getDeleted()).as("S1, its two pages, S2 and its page").isEqualTo(5);
        assertThat(spaces.getHooksList()).extracting(HookOutcome::getHookId).containsExactly("broken");
        assertThat(spaces.getHooks(0).getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(spaces.getHooks(0).getErrorMessage()).contains("crashed");
    }

    @Test
    void aReconcileRunsNoPostHookAndIsRefusedToAHook() throws Exception {
        recordEverything();
        String run = extract(false, change(pageIn("S1", "P1")), marker("S1", "page"), marker(null, "space"),
                passCompleted());
        hook("summarize", hook -> hook.setAction(Action.ACTION_EXTRACT).setPhase(HookPhase.HOOK_PHASE_POST)
                .addEmits(EntityKind.newBuilder().setKind("summary").setPayloadType("google.protobuf.Duration")));
        Metadata chain = new Metadata();
        chain.put(HookChain.HEADER, "token-1");
        EntityServiceGrpc.EntityServiceBlockingStub fromHook =
                core.stub.withInterceptors(MetadataUtils.newAttachHeadersInterceptor(chain));

        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> fromHook.reconcileEntityScope(scoped(run, "S1"))))).isEqualTo("HOOK_REENTRANT");
        assertThat(reason(refused(Status.Code.FAILED_PRECONDITION,
                () -> fromHook.reconcileEntities(whole(run))))).isEqualTo("HOOK_REENTRANT");
        assertThat(core.stub.reconcileEntityScope(scoped(run, "S1")).getDeleted()).isEqualTo(1);

        assertThat(hooks.calls).isEmpty();
    }

    private void bind(boolean resolveAccess) {
        core.catalog.registerSink(RegisterSinkRequest.newBuilder().setEndpoint(endpoint).build());
        core.catalog.putSinkBinding(PutSinkBindingRequest.newBuilder().setBinding(SinkBinding.newBuilder()
                .setBindingId("b1").setSinkId("fake-sink").setConnectionId(CoreFixture.CONNECTION)
                .setResolveAccess(resolveAccess).setSettings(Any.pack(Duration.getDefaultInstance()))
                .setSecrets(Any.pack(Timestamp.getDefaultInstance()))).build());
    }

    /** The deliveries of one round. */
    private List<DeliverRequest> delivered() {
        int before = sink.received.size();
        core.service.deliveries().runDue();
        return List.copyOf(sink.received.subList(before, sink.received.size()));
    }

    @Test
    void theRowsDeletedAreDeliveredToTheBoundSinks() {
        bind(false);
        recordEverything();
        assertThat(delivered()).hasSize(6);
        String run = extract(false, change(pageIn("S1", "P1")), marker("S1", "page"), passCompleted());
        assertThat(delivered()).isEmpty();

        core.stub.reconcileEntityScope(scoped(run, "S1"));

        assertThat(delivered()).singleElement().satisfies(delivery -> {
            assertThat(delivery.getRunId()).isEqualTo(run);
            assertThat(delivery.getChange().getOperation()).isEqualTo(ChangeOperation.CHANGE_OPERATION_DELETE);
            assertThat(delivery.getChange().getEntity().getRef()).isEqualTo(ref("page", "P2"));
        });
    }

    /** Page P1 guarded by group G1, then a pass whose connection-level sweep no longer lists the group. */
    private String guardedPageWhoseGroupIsGone(boolean reconcile) {
        EntityRef group = ref("group", "G1");
        extract(false, change(connectionLevel("group", "G1")), change(pageIn("S1", "P1").toBuilder()
                .setAccess(EntityAccess.newBuilder().addControls(group)
                        .setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)).build()), passCompleted());
        assertThat(delivered()).hasSize(2);
        return extract(reconcile, marker(null, "group"), passCompleted());
    }

    private void theGuardedPageIsDeliveredWithoutItsGroup() {
        assertThat(delivered()).filteredOn(delivery -> delivery.getChange().getEntity().getRef()
                .equals(ref("page", "P1"))).singleElement().satisfies(delivery -> {
                    assertThat(delivery.getChange().getAccessOnly()).isTrue();
                    assertThat(delivery.getDeletedAccessControlsList()).containsExactly(ref("group", "G1"));
                    assertThat(delivery.getAccessControlsList()).isEmpty();
                });
    }

    @Test
    void anAccessControlAReconcileDeletesRefreshesTheRowsItGuarded() {
        bind(true);
        String run = guardedPageWhoseGroupIsGone(false);
        assertThat(delivered()).isEmpty();

        assertThat(core.stub.reconcileEntities(whole(run)).getDeleted()).isEqualTo(1);

        theGuardedPageIsDeliveredWithoutItsGroup();
    }

    @Test
    void aReconcileThatFailsPartWayRefreshesTheRowsTheControlsMarkedByThenGuarded() {
        bind(true);
        String run = guardedPageWhoseGroupIsGone(false);
        core.failingLedgerWrite = "Reconcile";
        core.answersBeforeFailure = 1;

        refused(Status.Code.INTERNAL, () -> core.stub.reconcileEntities(whole(run)));

        theGuardedPageIsDeliveredWithoutItsGroup();
    }

    @Test
    void anAccessRefreshCutShortIsFinishedForTheRowsOfEveryAccessControl() throws Exception {
        core.close();
        core = new CoreFixture(connector, 1);
        List<EntityRef> pages = List.of(ref("page", "P1"), ref("page", "P2"), ref("page", "P3"));
        for (EntityRef page : pages) {
            EntityRef group = ref("group", "G" + page.getNativeId());
            extract(false, change(connectionLevel("group", group.getNativeId())),
                    change(pageIn("S1", page.getNativeId()).toBuilder().setAccess(EntityAccess.newBuilder()
                            .addControls(group).setCompleteness(AclCompleteness.ACL_COMPLETENESS_COMPLETE)).build()),
                    passCompleted());
        }
        bind(true);
        long changed = core.ledgerWrite.takePosition(TakePositionRequest.getDefaultInstance()).getPosition();
        for (EntityRef page : pages) {
            EntityRef group = ref("group", "G" + page.getNativeId());
            core.ledgerWrite.recordAsset(RecordAssetRequest.newBuilder().setAsset(
                    row(group).toBuilder().setRevisionId("r2").setFingerprint("r2")).build());
        }

        new AccessRefresh(core.catalog, core.ledgerWrite).connection(CoreFixture.CONNECTION);

        assertThat(pages).allSatisfy(page -> assertThat(row(page).getAccessPosition()).isGreaterThan(changed));
    }

    @Test
    void anAccessControlThePassItselfReconcilesRefreshesTheRowsItGuarded() {
        bind(true);
        String run = guardedPageWhoseGroupIsGone(true);
        assertThat(run(run).getReconciled()).isEqualTo(1);

        theGuardedPageIsDeliveredWithoutItsGroup();
    }
}
