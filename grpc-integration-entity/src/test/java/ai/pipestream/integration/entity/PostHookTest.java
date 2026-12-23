package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookFailurePolicy;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookServiceGrpc;
import ai.pipestream.integration.v1.InvokeEntityActionRequest;
import ai.pipestream.integration.v1.InvokeEntityActionResponse;
import ai.pipestream.integration.v1.InvokeRequest;
import ai.pipestream.integration.v1.InvokeResponse;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ProducerKind;
import ai.pipestream.integration.v1.RegisterHookRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Timestamp;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** POST hooks on the changes of Extract runs and custom actions, over a real catalog and ledger. */
class PostHookTest {

    /** A POST hook that emits one {@code summary} per page, or what a test sets. */
    private static final class SummaryHook extends HookServiceGrpc.HookServiceImplBase {

        private final List<InvokeRequest> calls = new CopyOnWriteArrayList<>();
        private volatile Status failure;
        private volatile String failingPage = "";
        private volatile String emittedKind = "summary";
        private volatile String suffix = "/summary";

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            calls.add(request);
            if (failure != null && (failingPage.isEmpty()
                    || failingPage.equals(request.getSubject().getRef().getNativeId()))) {
                observer.onError(failure.asRuntimeException());
                return;
            }
            long seconds;
            try {
                seconds = request.getSubject().getPayload().unpack(Timestamp.class).getSeconds();
            } catch (InvalidProtocolBufferException e) {
                observer.onError(e);
                return;
            }
            EntityRef subject = request.getSubject().getRef();
            observer.onNext(InvokeResponse.newBuilder().setChange(Change.newBuilder().setChangeId("s1")
                    .setOperation(ChangeOperation.CHANGE_OPERATION_UPSERT).setEntity(Entity.newBuilder()
                            .setRef(EntityRef.newBuilder().setKind(emittedKind)
                                    .setNativeId(subject.getNativeId() + suffix))
                            .setTitle("Summary of " + subject.getNativeId())
                            .setPayload(Any.pack(Duration.newBuilder().setSeconds(seconds).build())))).build());
            observer.onNext(InvokeResponse.newBuilder().setCompleted(HookCompleted.newBuilder().setEmitted(1))
                    .build());
            observer.onCompleted();
        }
    }

    private final WritingConnector connector = new WritingConnector();
    private final SummaryHook summaries = new SummaryHook();
    private final String hookName = InProcessServerBuilder.generateName();
    private CoreFixture core;
    private Server hookServer;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        hookServer = InProcessServerBuilder.forName(hookName).directExecutor().addService(summaries).build().start();
    }

    @AfterEach
    void stop() {
        hookServer.shutdownNow();
        core.close();
    }

    private void register(HookFailurePolicy policy) {
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(HookRegistration.newBuilder()
                .setHookId("summarize").setVersion("1").setAction(Action.ACTION_EXTRACT)
                .setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId("fake").setEndpoint(hookName).addKinds("page")
                .setFailurePolicy(policy).addEmits(EntityKind.newBuilder().setKind("summary")
                        .setPayloadType("google.protobuf.Duration"))).build());
    }

    private static ExtractEvent change(Entity entity) {
        return ExtractEvent.newBuilder().setChange(upsert(entity.getRef().getNativeId(), entity)).build();
    }

    private static ExtractEvent passCompleted() {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                .addCursors(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor("c1"))).build();
    }

    /** Runs one Extract pass over the frames and returns its log. */
    private List<WatchRunResponse> extract(ExtractEvent... frames) {
        connector.extractFrames = List.of(frames);
        Run run = core.stub.startExtract(StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun();
        List<WatchRunResponse> log = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder()
                .setRunId(run.getRunId()).build()).forEachRemaining(log::add);
        return log;
    }

    /** A row of the connector, or for kind {@code summary} of the hook, which owns that kind. */
    private Asset row(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(kind.equals("summary")
                ? summary(nativeId) : ref(kind, nativeId)).build()).getAsset();
    }

    private static EntityRef summary(String nativeId) {
        return ref("summary", nativeId).toBuilder().setConnectorId("summarize").build();
    }

    @Test
    void aPostHookRunsOnEachRecordedChangeAndItsOutputIsRecordedWithLineage() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);

        List<WatchRunResponse> log = extract(change(page("P1", "v1", 5)), change(page("P2", "v1", 6)),
                passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(summaries.calls).hasSize(2);
        InvokeRequest call = summaries.calls.getFirst();
        assertThat(call.getAction()).isEqualTo(Action.ACTION_EXTRACT);
        assertThat(call.getPhase()).isEqualTo(HookPhase.HOOK_PHASE_POST);
        assertThat(call.getSubject().getRef()).isEqualTo(ref("page", "P1"));
        assertThat(call.getActionRequest().is(StartExtractRequest.class)).isTrue();
        assertThat(call.getChainToken()).isNotEmpty();
        List<HookOutcome> outcomes = log.stream().filter(WatchRunResponse::hasHook).map(WatchRunResponse::getHook)
                .toList();
        assertThat(outcomes).extracting(HookOutcome::getResult, HookOutcome::getEmitted, HookOutcome::getPhase)
                .containsOnly(tuple(HookResult.HOOK_RESULT_COMPLETED, 1,
                        HookPhase.HOOK_PHASE_POST));
        assertThat(outcomes.getFirst().getSubject()).isEqualTo(EntityRevision.newBuilder()
                .setRef(ref("page", "P1")).setRevisionId("v1").build());
        Change derived = log.stream().filter(WatchRunResponse::hasDerived).map(WatchRunResponse::getDerived)
                .findFirst().orElseThrow();
        assertThat(derived.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_DERIVED);
        assertThat(derived.getRowVersion()).isPositive();
        Asset summary = row("summary", "P1/summary");
        assertThat(summary.getLineage().getDerivedFromList()).containsExactly(EntityRevision.newBuilder()
                .setRef(ref("page", "P1")).setRevisionId("v1").build());
        assertThat(summary.getLineage().getProducerKind()).isEqualTo(ProducerKind.PRODUCER_KIND_HOOK);
        assertThat(summary.getLineage().getProducerId()).isEqualTo("summarize");
        assertThat(summary.getLineage().getDepth()).isEqualTo(1);
        assertThat(summary.getRevisionId()).isEqualTo(derived.getEntity().getRevisionId()).hasSize(64);
        assertThat(row("page", "P1").getHookRunsList()).singleElement()
                .satisfies(run -> assertThat(run.getRevisionId()).isEqualTo("v1"));
    }

    @Test
    void aHookOutputIsRecordedUnderTheHooksIdAndTheSubjectsConnection() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);

        List<WatchRunResponse> log = extract(change(page("P1", "v1", 5)), passCompleted());

        EntityRef summary = summary("P1/summary");
        assertThat(summary.getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
        assertThat(log.stream().filter(WatchRunResponse::hasDerived).map(WatchRunResponse::getDerived)
                .map(derived -> derived.getEntity().getRef())).containsExactly(summary);
        assertThat(core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(summary).build()).getAsset()
                .getAssetId()).isEqualTo("summarize:conn-1:summary:P1/summary");
        assertThat(summaries.calls.getFirst().getConnectorId()).isEqualTo("fake");
        assertThat(core.ledger.listAssets(ListAssetsRequest.newBuilder().setConnectorId("summarize").build())
                .getAssetsList()).extracting(Asset::getRef).containsExactly(summary);
        assertThat(core.ledger.listAssets(ListAssetsRequest.newBuilder().setConnectorId("fake").build())
                .getAssetsList()).extracting(Asset::getRef).containsExactly(ref("page", "P1"));
        assertThat(core.ledger.listAssets(ListAssetsRequest.newBuilder().setProducerId("summarize")
                .setDerivedFrom(ref("page", "P1")).build()).getAssetsList()).extracting(Asset::getRef)
                .containsExactly(summary);
    }

    @Test
    void aHookRunsOnceARevisionAndAgainOnTheNextWithTheSameDerivedRevisionForTheSameInput() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);
        extract(change(page("P1", "v1", 5)), passCompleted());
        String first = row("summary", "P1/summary").getRevisionId();

        extract(change(page("P1", "v1", 5)), passCompleted());
        assertThat(summaries.calls).hasSize(1);

        extract(change(page("P1", "v2", 7)), passCompleted());
        assertThat(summaries.calls).hasSize(2);
        assertThat(row("summary", "P1/summary").getRevisionId()).isNotEqualTo(first);
        assertThat(row("page", "P1").getHookRunsList()).singleElement()
                .satisfies(run -> assertThat(run.getRevisionId()).isEqualTo("v2"));
    }

    @Test
    void anOutputTheNextRevisionNoLongerEmitsIsDeletedWithTheHooksLineage() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);
        extract(change(page("P1", "v1", 5)), change(page("P2", "v1", 6)), passCompleted());

        summaries.suffix = "/digest";
        List<WatchRunResponse> log = extract(change(page("P1", "v2", 7)), passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(row("summary", "P1/summary").hasDeletedAt()).isTrue();
        assertThat(row("summary", "P1/digest").hasDeletedAt()).isFalse();
        assertThat(row("summary", "P2/summary").hasDeletedAt()).isFalse();
        Change tombstone = log.stream().filter(WatchRunResponse::hasDerived).map(WatchRunResponse::getDerived)
                .filter(c -> c.getOperation() == ChangeOperation.CHANGE_OPERATION_DELETE).findFirst().orElseThrow();
        assertThat(tombstone.getEntity().getRef()).isEqualTo(summary("P1/summary"));
        assertThat(tombstone.getSource()).isEqualTo(ChangeSource.CHANGE_SOURCE_DERIVED);
        assertThat(tombstone.getEntity().getLineage().getProducerId()).isEqualTo("summarize");
        assertThat(tombstone.getEntity().getLineage().getDerivedFromList()).containsExactly(EntityRevision
                .newBuilder().setRef(ref("page", "P1")).setRevisionId("v2").build());
    }

    @Test
    void aFailedHookSupersedesNothing() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE);
        extract(change(page("P1", "v1", 5)), passCompleted());

        summaries.failure = Status.INTERNAL.withDescription("parser crashed");
        extract(change(page("P1", "v2", 7)), passCompleted());

        assertThat(row("summary", "P1/summary").hasDeletedAt()).isFalse();
    }

    @Test
    void aFailedHookThatFailsTheActionFailsTheRunAndStoresNoCheckpoint() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);
        summaries.failure = Status.INTERNAL.withDescription("parser crashed")
                .withCause(new IllegalStateException("at the parser"));

        List<WatchRunResponse> log = extract(change(page("P1", "v1", 5)), passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(core.stub.getRun(GetRunRequest.newBuilder().setRunId(log.getLast().getCompleted().getRunId())
                .build()).getRun().getError().getMessage())
                .isEqualTo("hook summarize failed on page P1: INTERNAL: parser crashed");
        assertThat(log.stream().filter(WatchRunResponse::hasHook).map(WatchRunResponse::getHook)
                .map(outcome -> tuple(outcome.getResult(), outcome.getErrorMessage())))
                .containsExactly(tuple(HookResult.HOOK_RESULT_FAILED, "INTERNAL: parser crashed"));
        assertThat(core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getCheckpoint().getCursorsList()).isEmpty();
        assertThat(row("page", "P1").getHookRunsList()).isEmpty();
    }

    private static ExtractEvent marker(String space, String cursor) {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setScope(ref("space", space))
                .setCursor(cursor)).build();
    }

    @Test
    void aFailedHookStoresNoCursorOfItsScopeAndKeepsThoseOfTheScopesBefore() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);
        summaries.failure = Status.INTERNAL.withDescription("parser crashed");
        summaries.failingPage = "P2";

        List<WatchRunResponse> log = extract(change(page("P1", "v1", 5)), marker("S1", "a1"),
                change(page("P2", "v1", 5).toBuilder().setScope(ref("space", "S2")).build()), marker("S2", "b1"),
                passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getCheckpoint().getCursorsList())
                .containsExactly(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor("a1").build());
    }

    @Test
    void aFailedContinueHookIsReportedAndRunsAgainWhenTheRowIsReadAgain() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_CONTINUE);
        summaries.emittedKind = "unknown";

        List<WatchRunResponse> log = extract(change(page("P1", "v1", 5)), passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        HookOutcome outcome = log.stream().filter(WatchRunResponse::hasHook).map(WatchRunResponse::getHook)
                .findFirst().orElseThrow();
        assertThat(outcome.getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(outcome.getErrorMessage()).contains("emits no kind unknown");
        assertThat(row("page", "P1").getHookRunsList()).isEmpty();

        summaries.emittedKind = "summary";
        extract(change(page("P1", "v1", 5)), passCompleted());
        assertThat(summaries.calls).hasSize(2);
        assertThat(row("page", "P1").getHookRunsList()).hasSize(1);
    }

    private List<InvokeEntityActionResponse> copyPage(long seconds) {
        List<InvokeEntityActionResponse> frames = new ArrayList<>();
        core.stub.invokeEntityAction(InvokeEntityActionRequest.newBuilder().setRef(ref("page", "P1"))
                .setCustomActionId("copy_page").setRequest(Any.pack(Duration.newBuilder().setSeconds(seconds)
                        .build())).build()).forEachRemaining(frames::add);
        return frames;
    }

    @Test
    void theEchoOfTheActionsOwnWriteRunsNoHook() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);

        List<InvokeEntityActionResponse> frames = copyPage(1);

        assertThat(frames).extracting(InvokeEntityActionResponse::getEventCase).containsExactly(
                InvokeEntityActionResponse.EventCase.RESULT, InvokeEntityActionResponse.EventCase.RECEIPT,
                InvokeEntityActionResponse.EventCase.CHANGE);
        assertThat(frames.get(2).getChange().getSelfWrite()).isTrue();
        assertThat(summaries.calls).isEmpty();
    }

    @Test
    void aPostHookRunsOnTheChangesACustomActionAnswers() {
        register(HookFailurePolicy.HOOK_FAILURE_POLICY_FAIL_ACTION);

        List<InvokeEntityActionResponse> frames = copyPage(3);

        assertThat(frames).extracting(InvokeEntityActionResponse::getEventCase).containsExactly(
                InvokeEntityActionResponse.EventCase.RESULT, InvokeEntityActionResponse.EventCase.RECEIPT,
                InvokeEntityActionResponse.EventCase.CHANGE, InvokeEntityActionResponse.EventCase.CHANGE,
                InvokeEntityActionResponse.EventCase.HOOK);
        assertThat(frames.get(3).getChange().getEntity().getLineage().getProducedBy())
                .isEqualTo(Action.ACTION_CUSTOM);
        assertThat(summaries.calls.getFirst().getAction()).isEqualTo(Action.ACTION_CUSTOM);
        assertThat(summaries.calls.getFirst().getActionRequest().is(InvokeEntityActionRequest.class)).isTrue();
        assertThat(row("summary", "P2/summary").getLineage().getDerivedFrom(0).getRef())
                .isEqualTo(ref("page", "P2"));
    }
}
