package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.HookCompleted;
import ai.pipestream.integration.v1.HookPhase;
import ai.pipestream.integration.v1.HookRegistration;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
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
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** POST hooks on the rows of Extract runs and custom actions, over a real catalog and ledger. */
class PostHookTest {

    /** A POST hook that emits one {@code summary} per page, or what a test sets. */
    private static final class SummaryHook extends HookServiceGrpc.HookServiceImplBase {

        private final List<InvokeRequest> calls = new CopyOnWriteArrayList<>();
        private volatile Status failure;
        /** While true, a call is received and never answered. */
        private volatile boolean silent;
        /** Runs before a call is answered. */
        private volatile Runnable before = () -> { };
        private volatile String emittedKind = "summary";
        private volatile String suffix = "/summary";

        @Override
        public void invoke(InvokeRequest request, StreamObserver<InvokeResponse> observer) {
            calls.add(request);
            before.run();
            if (silent) {
                return;
            }
            if (failure != null) {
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

    private static HookRegistration.Builder summarize(String version) {
        return HookRegistration.newBuilder().setHookId("summarize").setVersion(version)
                .setAction(Action.ACTION_EXTRACT).setPhase(HookPhase.HOOK_PHASE_POST).setConnectorId("fake")
                .addKinds("page").addEmits(EntityKind.newBuilder().setKind("summary")
                        .setPayloadType("google.protobuf.Duration"));
    }

    private void register(HookRegistration.Builder hook) {
        core.catalog.registerHook(RegisterHookRequest.newBuilder().setHook(hook.setEndpoint(hookName))
                .setReplace(true).build());
    }

    private void register() {
        register(summarize("1"));
    }

    private static ExtractEvent change(Entity entity) {
        return ExtractEvent.newBuilder().setChange(upsert(entity.getRef().getNativeId(), entity)).build();
    }

    private static ExtractEvent passCompleted() {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                .addCursors(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor("c1"))).build();
    }

    /** Runs one Extract pass over the frames, then the hooks on what is due, and returns the log of the pass. */
    private List<WatchRunResponse> extract(ExtractEvent... frames) {
        List<WatchRunResponse> log = pass(frames);
        core.service.postHooks().runDue();
        return log;
    }

    /** Runs one Extract pass over the frames and returns its log. */
    private List<WatchRunResponse> pass(ExtractEvent... frames) {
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

    /** The one hook run recorded on a page. */
    private HookRun ran(String page) {
        List<HookRun> runs = row("page", page).getHookRunsList();
        assertThat(runs).hasSize(1);
        return runs.getFirst();
    }

    @Test
    void aPostHookRunsOnEachRecordedRowAndItsOutputIsRecordedWithLineage() {
        register();

        List<WatchRunResponse> log = extract(change(page("P1", "v1", 5)), change(page("P2", "v1", 6)),
                passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(log).extracting(WatchRunResponse::getEventCase).containsExactly(
                WatchRunResponse.EventCase.CONNECTOR, WatchRunResponse.EventCase.CONNECTOR,
                WatchRunResponse.EventCase.CONNECTOR, WatchRunResponse.EventCase.COMPLETED);
        assertThat(summaries.calls).extracting(call -> call.getSubject().getRef())
                .containsExactly(ref("page", "P1"), ref("page", "P2"));
        InvokeRequest call = summaries.calls.getFirst();
        assertThat(call.getAction()).isEqualTo(Action.ACTION_EXTRACT);
        assertThat(call.getPhase()).isEqualTo(HookPhase.HOOK_PHASE_POST);
        assertThat(call.getConnectorId()).isEqualTo("fake");
        assertThat(call.getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
        assertThat(call.getRunId()).isEqualTo(log.getLast().getCompleted().getRunId());
        assertThat(call.getSubject()).isEqualTo(log.getFirst().getConnector().getChange().getEntity());
        assertThat(call.hasActionRequest()).isFalse();
        assertThat(call.getChainToken()).isNotEmpty();
        Asset summary = row("summary", "P1/summary");
        assertThat(summary.getRowVersion()).isPositive();
        assertThat(summary.getRunId()).isEqualTo(call.getRunId());
        assertThat(summary.getLineage().getDerivedFromList()).containsExactly(EntityRevision.newBuilder()
                .setRef(ref("page", "P1")).setRevisionId("v1").build());
        assertThat(summary.getLineage().getProducerKind()).isEqualTo(ProducerKind.PRODUCER_KIND_HOOK);
        assertThat(summary.getLineage().getProducerId()).isEqualTo("summarize");
        assertThat(summary.getLineage().getProducedBy()).isEqualTo(Action.ACTION_EXTRACT);
        assertThat(summary.getLineage().getDepth()).isEqualTo(1);
        assertThat(summary.getRevisionId()).hasSize(64);
        assertThat(ran("P1").toBuilder().clearEndedAt().build()).isEqualTo(HookRun.newBuilder()
                .setHookId("summarize").setHookVersion("1").setRevisionId("v1")
                .setResult(HookResult.HOOK_RESULT_COMPLETED).setAttempts(1).build());
    }

    @Test
    void aHookOutputIsRecordedUnderTheHooksIdAndTheSubjectsConnection() {
        register();

        extract(change(page("P1", "v1", 5)), passCompleted());

        EntityRef summary = summary("P1/summary");
        assertThat(summary.getConnectionId()).isEqualTo(CoreFixture.CONNECTION);
        assertThat(core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(summary).build()).getAsset()
                .getAssetId()).isEqualTo("summarize:conn-1:summary:P1/summary");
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
        register();
        extract(change(page("P1", "v1", 5)), passCompleted());
        String first = row("summary", "P1/summary").getRevisionId();

        extract(change(page("P1", "v1", 5)), passCompleted());
        assertThat(summaries.calls).hasSize(1);

        extract(change(page("P1", "v2", 7)), passCompleted());
        assertThat(summaries.calls).hasSize(2);
        assertThat(row("summary", "P1/summary").getRevisionId()).isNotEqualTo(first);
        assertThat(ran("P1").getRevisionId()).isEqualTo("v2");
    }

    @Test
    void aHookRunsOnTheRowsWrittenAfterItsVersionWasRegisteredAndOnTheEarlierOnesWithBackfill() {
        extract(change(page("P1", "v1", 5)), passCompleted());
        register();
        extract(change(page("P2", "v1", 6)), passCompleted());
        assertThat(summaries.calls).extracting(call -> call.getSubject().getRef().getNativeId())
                .containsExactly("P2");

        register(summarize("2"));
        core.service.postHooks().runDue();
        assertThat(summaries.calls).hasSize(1);

        register(summarize("3").setBackfill(true));
        core.service.postHooks().runDue();
        assertThat(summaries.calls).extracting(call -> call.getSubject().getRef().getNativeId())
                .containsExactly("P2", "P1", "P2");
        assertThat(ran("P2").getHookVersion()).isEqualTo("3");
    }

    @Test
    void anOutputTheNextRevisionNoLongerEmitsIsDeletedWithTheHooksLineage() {
        register();
        extract(change(page("P1", "v1", 5)), change(page("P2", "v1", 6)), passCompleted());

        summaries.suffix = "/digest";
        extract(change(page("P1", "v2", 7)), passCompleted());

        Asset tombstone = row("summary", "P1/summary");
        assertThat(tombstone.hasDeletedAt()).isTrue();
        assertThat(tombstone.getLineage().getProducerId()).isEqualTo("summarize");
        assertThat(row("summary", "P1/digest").hasDeletedAt()).isFalse();
        assertThat(row("summary", "P2/summary").hasDeletedAt()).isFalse();
    }

    @Test
    void aFailureIsRecordedOnTheRowAndNeitherFailsTheRunNorHoldsItsCursor() {
        register();
        extract(change(page("P1", "v1", 5)), passCompleted());
        summaries.failure = Status.INTERNAL.withDescription("parser crashed")
                .withCause(new IllegalStateException("at the parser"));

        List<WatchRunResponse> log = extract(change(page("P1", "v2", 7)), passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getCheckpoint().getCursorsList())
                .extracting(ScopeCursor::getCursor).containsExactly("c1");
        assertThat(ran("P1").getRevisionId()).isEqualTo("v2");
        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(ran("P1").getErrorMessage()).isEqualTo("INTERNAL: parser crashed");
        assertThat(row("summary", "P1/summary").hasDeletedAt()).isFalse();

        summaries.failure = null;
        extract(change(page("P1", "v2", 7)), passCompleted());
        assertThat(summaries.calls).hasSize(2);
        extract(change(page("P1", "v3", 8)), passCompleted());
        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_COMPLETED);
    }

    @Test
    void anOutputTheCoreRefusesFailsTheInvocation() {
        register();
        summaries.emittedKind = "unknown";

        extract(change(page("P1", "v1", 5)), passCompleted());

        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(ran("P1").getErrorMessage()).contains("emits no kind unknown");
    }

    @Test
    void aRunCompletesAndStoresItsCursorWhileAHookDoesNotAnswer() throws Exception {
        register();
        summaries.silent = true;
        core.service.startPostHooks();

        List<WatchRunResponse> log = pass(change(page("P1", "v1", 5)), passCompleted());

        assertThat(log.getLast().getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getCheckpoint().getCursorsList()).hasSize(1);
        await(() -> summaries.calls.size() == 1);
        assertThat(row("page", "P1").getHookRunsList()).isEmpty();
    }

    @Test
    void aStartedHookRunsOnARowAsSoonAsItIsWritten() throws Exception {
        register();
        core.service.startPostHooks();

        pass(change(page("P1", "v1", 5)), passCompleted());

        await(() -> row("page", "P1").getHookRunsCount() == 1);
        assertThat(row("summary", "P1/summary").getRevisionId()).isNotEmpty();
    }

    @Test
    void anUnavailableHookIsPausedAndTheRowStaysDue() {
        register();
        summaries.failure = Status.UNAVAILABLE.withDescription("restarting");

        extract(change(page("P1", "v1", 5)), passCompleted());

        assertThat(core.service.postHooks().backoff("summarize")).contains(java.time.Duration.ofSeconds(2));
        assertThat(row("page", "P1").getHookRunsList()).isEmpty();

        core.service.postHooks().runDue();
        assertThat(summaries.calls).as("paused").hasSize(1);
    }

    @Test
    void aPausedHookRunsAgainOnceThePauseEnds() throws Exception {
        register();
        summaries.failure = Status.UNAVAILABLE;
        core.service.startPostHooks();
        pass(change(page("P1", "v1", 5)), passCompleted());
        await(() -> summaries.calls.size() == 1);

        summaries.failure = null;

        await(() -> row("page", "P1").getHookRunsCount() == 1);
        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_COMPLETED);
        assertThat(ran("P1").getAttempts()).as("an UNAVAILABLE is not counted").isEqualTo(1);
    }

    @Test
    void aTimeoutIsTriedAgainUntilTheAttemptsOfTheHookAreUsed() throws Exception {
        register(summarize("1").setMaxAttempts(2).setTimeout(Duration.newBuilder().setNanos(200_000_000)));
        summaries.silent = true;
        core.service.startPostHooks();

        pass(change(page("P1", "v1", 5)), change(page("P2", "v1", 5)), passCompleted());

        await(() -> summaries.calls.size() == 1);
        assertThat(row("page", "P1").getHookRunsList()).isEmpty();
        await(() -> row("page", "P1").getHookRunsCount() == 1);
        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_TIMED_OUT);
        assertThat(ran("P1").getAttempts()).isEqualTo(2);
        assertThat(ran("P1").getErrorMessage()).isEqualTo("no answer within PT0.2S");
        summaries.silent = false;
        await(() -> row("page", "P2").getHookRunsCount() == 1);
        assertThat(ran("P2").getResult()).isEqualTo(HookResult.HOOK_RESULT_COMPLETED);
    }

    @Test
    void whatAHookMadeOfARevisionTheRowLeftMeanwhileIsNotRecordedAndTheNextRevisionIsDue() {
        register();
        summaries.before = () -> {
            summaries.before = () -> { };
            pass(change(page("P1", "v2", 7)), passCompleted());
        };

        extract(change(page("P1", "v1", 5)), passCompleted());
        assertThat(row("page", "P1").getHookRunsList()).isEmpty();
        core.service.postHooks().runDue();

        assertThat(summaries.calls).extracting(call -> call.getSubject().getRevisionId())
                .containsExactly("v1", "v2");
        assertThat(ran("P1").getRevisionId()).isEqualTo("v2");
        assertThat(row("summary", "P1/summary").getLineage().getDerivedFrom(0).getRevisionId()).isEqualTo("v2");
    }

    @Test
    void anEntityWhoseEnvelopeIsLostIsFetchedAgainForTheHook() {
        register();
        Entity page = page("P1", "v1", 5);
        pass(change(page), passCompleted());
        core.payloads.remove(row("page", "P1").getAssetId());
        connector.fetched = page;

        core.service.postHooks().runDue();

        assertThat(summaries.calls).singleElement()
                .satisfies(call -> assertThat(call.getSubject().getPayload()).isEqualTo(page.getPayload()));
        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_COMPLETED);
    }

    @Test
    void anEntityThatCannotBeFetchedAgainFailsTheHookOnTheRow() {
        register();
        pass(change(page("P1", "v1", 5)), change(page("P2", "v1", 5)), passCompleted());
        core.payloads.remove(row("page", "P1").getAssetId());
        connector.fetchFailure = Status.PERMISSION_DENIED.withDescription("no longer shared").asRuntimeException();

        core.service.postHooks().runDue();

        assertThat(ran("P1").getResult()).isEqualTo(HookResult.HOOK_RESULT_FAILED);
        assertThat(ran("P1").getErrorMessage())
                .isEqualTo("fetching the entity again failed: PERMISSION_DENIED: no longer shared");
        assertThat(ran("P2").getResult()).isEqualTo(HookResult.HOOK_RESULT_COMPLETED);
    }

    @Test
    void anEntityTheSourceNoLongerHoldsIsDeletedAndTheHookDoesNotRunOnIt() {
        register();
        pass(change(page("P1", "v1", 5).toBuilder().setObservedAt(Timestamp.newBuilder().setSeconds(1)).build()),
                passCompleted());
        core.payloads.remove(row("page", "P1").getAssetId());

        core.service.postHooks().runDue();

        assertThat(row("page", "P1").hasDeletedAt()).isTrue();
        assertThat(summaries.calls).isEmpty();
    }

    /** Waits until a condition holds; fails after 15 seconds. */
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime()).as("waited 15 seconds").isLessThan(end);
            Thread.sleep(20);
        }
    }

    private List<InvokeEntityActionResponse> copyPage(long seconds) {
        List<InvokeEntityActionResponse> frames = new ArrayList<>();
        core.stub.invokeEntityAction(InvokeEntityActionRequest.newBuilder().setRef(ref("page", "P1"))
                .setCustomActionId("copy_page").setRequest(Any.pack(Duration.newBuilder().setSeconds(seconds)
                        .build())).build()).forEachRemaining(frames::add);
        core.service.postHooks().runDue();
        return frames;
    }

    @Test
    void theEchoOfTheActionsOwnWriteRunsNoHook() {
        register();

        List<InvokeEntityActionResponse> frames = copyPage(1);

        assertThat(frames).extracting(InvokeEntityActionResponse::getEventCase).containsExactly(
                InvokeEntityActionResponse.EventCase.RESULT, InvokeEntityActionResponse.EventCase.RECEIPT,
                InvokeEntityActionResponse.EventCase.CHANGE);
        assertThat(frames.get(2).getChange().getSelfWrite()).isTrue();
        assertThat(summaries.calls).isEmpty();
    }

    @Test
    void aPostHookRunsOnTheChangesACustomActionAnswersAndTheActionDoesNotWaitForIt() {
        register();

        List<InvokeEntityActionResponse> frames = copyPage(3);

        assertThat(frames).extracting(InvokeEntityActionResponse::getEventCase).containsExactly(
                InvokeEntityActionResponse.EventCase.RESULT, InvokeEntityActionResponse.EventCase.RECEIPT,
                InvokeEntityActionResponse.EventCase.CHANGE);
        assertThat(summaries.calls).singleElement()
                .satisfies(call -> assertThat(call.getAction()).isEqualTo(Action.ACTION_EXTRACT));
        assertThat(row("summary", "P2/summary").getLineage().getDerivedFrom(0).getRef())
                .isEqualTo(ref("page", "P2"));
    }
}
