package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PassRecorded;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import com.google.rpc.RetryInfo;
import io.grpc.Status;
import io.grpc.protobuf.StatusProto;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Watch runs over a real catalog and ledger and a fake connector's WatchChanges. */
class WatchRunTest {

    /** The time the full sweeps of the scripts count from. */
    private static final Timestamp SWEPT_AT = WritingConnector.READ_AT.toBuilder()
            .setSeconds(WritingConnector.READ_AT.getSeconds() + 60).build();

    private final WritingConnector connector = new WritingConnector();
    private CoreFixture core;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
    }

    @AfterEach
    void stop() {
        core.close();
    }

    private static ExtractEvent change(Entity entity) {
        return ExtractEvent.newBuilder().setChange(upsert(entity.getRef().getNativeId(), entity)).build();
    }

    private static Entity space(String nativeId) {
        return Entity.newBuilder().setRef(ref("space", nativeId)).setRevisionId("s1")
                .setObservedAt(WritingConnector.READ_AT).setPayload(Any.pack(Timestamp.getDefaultInstance())).build();
    }

    private static ExtractEvent deleted(String kind, String nativeId) {
        return ExtractEvent.newBuilder().setChange(Change.newBuilder().setChangeId("d-" + nativeId)
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setSource(ChangeSource.CHANGE_SOURCE_EVENT)
                .setOccurredAt(WritingConnector.READ_AT)
                .setEntity(Entity.newBuilder().setRef(ref(kind, nativeId)))).build();
    }

    private static ExtractEvent marker() {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setScope(ref("space", "S1"))
                .addEnumeratedKinds("page").setStartedAt(WritingConnector.READ_AT)).build();
    }

    /** The marker as a WatchChanges stream sends it for a scope whose full sweep counts from {@link #SWEPT_AT}. */
    private static ExtractEvent fullSweepMarker() {
        return ExtractEvent.newBuilder().setScopeCompleted(marker().getScopeCompleted().toBuilder()
                .setFullSweepAt(SWEPT_AT).setCompletedAt(WritingConnector.READ_AT)).build();
    }

    private static ScopeCursor cursor(String cursor) {
        return ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor(cursor).build();
    }

    /** The entry as stored for a scope whose last full sweep counts from {@link #SWEPT_AT}. */
    private static ScopeCursor swept(String cursor) {
        return cursor(cursor).toBuilder().setFullSweepAt(SWEPT_AT).build();
    }

    private static ExtractEvent passCompleted(String cursor, boolean full) {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder().setFull(full)
                .setCompletedAt(WritingConnector.READ_AT)
                .addCursors(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor(cursor))).build();
    }

    /** A stream that sends the frames, then waits until it is cancelled. */
    private static WritingConnector.WatchScript waiting(ExtractEvent... frames) {
        List<ExtractEvent> all = new ArrayList<>(Arrays.asList(frames));
        all.add(null);
        return new WritingConnector.WatchScript(all, null);
    }

    private static StartWatchRequest.Builder request() {
        return StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION);
    }

    private Run startWatch(StartWatchRequest request) {
        return core.stub.startWatch(request).getRun();
    }

    private Run run(String runId) {
        return core.stub.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    /** Reads the run until it matches, for up to ten seconds. */
    private Run until(String runId, Predicate<Run> done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        Run run = run(runId);
        while (!done.test(run) && System.nanoTime() < deadline) {
            Thread.sleep(20);
            run = run(runId);
        }
        assertThat(done).as("run %s reached the expected state: %s", runId, run).accepts(run);
        return run;
    }

    /** The WatchChanges opens the connector received, waiting for up to ten seconds until there are {@code count}. */
    private List<WatchOpen> opens(int count) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            List<WatchOpen> opens = connector.calls.stream().filter(WatchOpen.class::isInstance)
                    .map(WatchOpen.class::cast).toList();
            if (opens.size() >= count) {
                return opens;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("fewer than " + count + " WatchChanges opens: " + connector.calls);
    }

    private List<WatchRunResponse> frames(String runId) {
        List<WatchRunResponse> frames = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(frames::add);
        return frames;
    }

    private Asset row(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref(kind, nativeId)).build()).getAsset();
    }

    private List<ScopeCursor> checkpoint() {
        return core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getCheckpoint().getCursorsList();
    }

    private Run cancel(String runId) {
        return core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    @Test
    void aWatchRunRecordsEachPassUnderItsOwnIdAndAcksEveryFrame() throws Exception {
        connector.watchScripts.add(waiting(change(space("S1")), change(page("P1", "v1", 1)), marker(),
                passCompleted("c1", true), change(page("P2", "v1", 2)), passCompleted("c2", false)));

        Run started = startWatch(request().setSkipInitialPass(true).setOptions(Any.pack(Duration.newBuilder()
                .setSeconds(1).build())).build());
        Run running = until(started.getRunId(), run -> run.getPasses() == 2);

        assertThat(started.getKind()).isEqualTo(RunKind.RUN_KIND_WATCH);
        assertThat(running.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
        assertThat(running.getEntityCountsMap()).containsEntry("space", 1L).containsEntry("page", 2L);
        assertThat(running.getCursorsList()).extracting(ScopeCursor::getCursor).containsExactly("c2");
        assertThat(running.hasLastPassAt()).isTrue();
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c2");
        assertThat(row("page", "P1").getRunId()).isEqualTo(started.getRunId() + "-pass-1");
        assertThat(row("page", "P2").getRunId()).isEqualTo(started.getRunId() + "-pass-2");
        assertThat(connector.acks).containsExactly(1L, 2L, 3L, 4L, 5L, 6L);
        WatchOpen open = opens(1).getFirst();
        assertThat(open.getRunId()).isEqualTo(started.getRunId());
        assertThat(open.getSkipInitialPass()).isTrue();
        assertThat(open.getSinceList()).isEmpty();
        assertThat(open.hasOptions()).isTrue();

        Run cancelled = cancel(started.getRunId());
        List<WatchRunResponse> frames = frames(started.getRunId());

        assertThat(cancelled.getState()).isEqualTo(RunState.RUN_STATE_CANCELLED);
        assertThat(frames).filteredOn(WatchRunResponse::hasPassRecorded).extracting(WatchRunResponse::getPassRecorded)
                .extracting(PassRecorded::getPass, PassRecorded::getPassRunId, PassRecorded::getFull)
                .containsExactly(tuple(1L, started.getRunId() + "-pass-1", true),
                        tuple(2L, started.getRunId() + "-pass-2", false));
        assertThat(frames.getLast().getCompleted().getPasses()).isEqualTo(2);
        assertThat(frames.getLast().getCompleted().getCheckpointStored()).isTrue();
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c2");
    }

    @Test
    void aFullSweepMarkerIsReconciledAndDatesTheCursorItsPassEndsWith() throws Exception {
        connector.watchScripts.add(waiting(change(page("P1", "v1", 1)), change(page("P9", "v1", 9)), marker(),
                passCompleted("c1", false), change(page("P1", "v1", 1)), fullSweepMarker(),
                passCompleted("c2", true), passCompleted("c3", false)));

        Run started = startWatch(request().setFullPassInterval(Duration.newBuilder().setSeconds(3600)).build());
        Run running = until(started.getRunId(), run -> run.getPasses() == 3);
        cancel(started.getRunId());
        List<PassRecorded> passes = frames(started.getRunId()).stream().filter(WatchRunResponse::hasPassRecorded)
                .map(WatchRunResponse::getPassRecorded).toList();

        assertThat(row("page", "P9").getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row("page", "P1").getStatus()).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(passes).extracting(PassRecorded::getReconciled).containsExactly(0, 1, 0);
        assertThat(passes).extracting(PassRecorded::getCursorsList).containsExactly(List.of(cursor("c1")),
                List.of(swept("c2")), List.of(swept("c3")));
        assertThat(running.getReconciled()).isEqualTo(1);
        assertThat(running.getCursorsList()).containsExactly(swept("c3"));
        assertThat(checkpoint()).containsExactly(swept("c3"));
        assertThat(opens(1).getFirst().getFullPassInterval().getSeconds()).isEqualTo(3600);
    }

    @Test
    void aFullSweepMarkerOfARunWithNoIntervalOrReconcileDeletesNothingAndStoresNoTime() throws Exception {
        connector.watchScripts.add(waiting(change(page("P9", "v1", 9)), passCompleted("c1", false),
                fullSweepMarker(), passCompleted("c2", true)));

        Run started = startWatch(request().build());
        Run running = until(started.getRunId(), run -> run.getPasses() == 2);

        assertThat(row("page", "P9").getStatus()).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(running.getCursorsList()).containsExactly(cursor("c2"));
        assertThat(checkpoint()).containsExactly(cursor("c2"));
    }

    @Test
    void anUnavailableStreamIsOpenedAgainFromTheStoredCheckpoint() throws Exception {
        com.google.rpc.Status unavailable = com.google.rpc.Status.newBuilder().setCode(Code.UNAVAILABLE_VALUE)
                .setMessage("down").addDetails(Any.pack(RetryInfo.newBuilder()
                        .setRetryDelay(Duration.newBuilder().setNanos(20_000_000)).build())).build();
        connector.watchScripts.add(new WritingConnector.WatchScript(List.of(change(page("P1", "v1", 1)),
                fullSweepMarker(), passCompleted("c1", true), change(page("P2", "v1", 2))),
                StatusProto.toStatusRuntimeException(unavailable)));
        connector.watchScripts.add(waiting(passCompleted("c3", false)));

        Run started = startWatch(request().setSkipInitialPass(true)
                .setFullPassInterval(Duration.newBuilder().setSeconds(3600)).build());
        Run running = until(started.getRunId(), run -> run.getPasses() == 2);
        List<WatchOpen> opens = opens(2);

        assertThat(running.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
        assertThat(opens.get(1).getSinceList()).containsExactly(swept("c1"));
        assertThat(opens.get(1).getSkipInitialPass()).isFalse();
        assertThat(checkpoint()).containsExactly(swept("c3"));
    }

    @Test
    void aStreamThatFailsForAnotherReasonFailsTheRunAndKeepsTheLastRecordedPass() throws Exception {
        connector.watchScripts.add(new WritingConnector.WatchScript(List.of(passCompleted("c1", true),
                change(page("P2", "v1", 2))), Status.PERMISSION_DENIED.withDescription("revoked")
                .asRuntimeException()));

        Run started = startWatch(request().build());
        Run failed = until(started.getRunId(), run -> run.getState() == RunState.RUN_STATE_FAILED);

        assertThat(failed.getError().getCode()).isEqualTo(Code.PERMISSION_DENIED_VALUE);
        assertThat(failed.getPasses()).isEqualTo(1);
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c1");
        assertThat(frames(started.getRunId()).getLast().getCompleted().getState())
                .isEqualTo(RunState.RUN_STATE_FAILED);
    }

    @Test
    void aDeletedScopeOpensTheStreamAgainWithAPassAtStart() throws Exception {
        connector.watchScripts.add(waiting(change(space("S1")), change(page("P1", "v1", 1)),
                passCompleted("c1", true), deleted("space", "S1")));
        connector.watchScripts.add(waiting());

        Run started = startWatch(request().setSkipInitialPass(true).build());
        List<WatchOpen> opens = opens(2);

        assertThat(row("space", "S1").getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(opens.get(1).getSkipInitialPass()).isFalse();
        assertThat(run(started.getRunId()).getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
    }

    @Test
    void aWatchRunTheStoreHoldsAsRunningOpensFromTheCheckpointWhenResumed() throws Exception {
        core.ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder()
                .setBeginPosition(core.ledgerWrite.beginPass(BeginPassRequest.newBuilder()
                        .setConnectionId(CoreFixture.CONNECTION).setRunId("run-left-pass-3").build()).getPosition())
                .setCheckpoint(Checkpoint.newBuilder()
                        .setConnectionId(CoreFixture.CONNECTION).setRunId("run-left-pass-3")
                        .addCursors(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor("c7"))).build());
        core.runs.put(Run.newBuilder().setRunId("run-left").setConnectionId(CoreFixture.CONNECTION)
                .setKind(RunKind.RUN_KIND_WATCH).setState(RunState.RUN_STATE_RUNNING).setPasses(3)
                .setWatchRequest(request().setSkipInitialPass(true)).setStartedAt(WritingConnector.READ_AT).build());
        connector.watchScripts.add(waiting(passCompleted("c8", false)));

        core.service.resumeRuns();
        Run running = until("run-left", run -> run.getPasses() == 4);
        WatchOpen open = opens(1).getFirst();

        assertThat(open.getSinceList()).extracting(ScopeCursor::getCursor).containsExactly("c7");
        assertThat(open.getSkipInitialPass()).isFalse();
        assertThat(running.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c8");
    }

    @Test
    void aWatchOverTheScopeOfARunningRunIsRefused() throws Exception {
        connector.extractFrames = Arrays.asList((ExtractEvent) null);
        Run extract = core.stub.startExtract(StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun();

        assertThatThrownBy(() -> startWatch(request().addScope(ref("space", "S1")).build()))
                .hasMessageContaining("FAILED_PRECONDITION");
        cancel(extract.getRunId());
        Run watch = startWatch(request().addScope(ref("space", "S1")).build());
        assertThat(watch.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
        assertThatThrownBy(() -> core.stub.startExtract(StartExtractRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build())).hasMessageContaining(watch.getRunId());
    }
}
