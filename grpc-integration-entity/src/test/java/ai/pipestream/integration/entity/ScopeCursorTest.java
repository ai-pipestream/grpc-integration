package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import ai.pipestream.integration.v1.ChangeSource;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PassRecorded;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.ReconcileEntityScopeRequest;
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
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * The cursors scope markers carry, in Extract and watch runs over a real
 * catalog and ledger: each scope is reconciled and its cursor stored at its
 * marker, and stays stored whatever happens to the rest of the pass.
 */
class ScopeCursorTest {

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

    private static ExtractEvent pageIn(String space, String nativeId) {
        return change(page(nativeId, "v1", 1).toBuilder().setScope(ref("space", space)).clearParents().build());
    }

    private static ExtractEvent space(String nativeId) {
        return change(Entity.newBuilder().setRef(ref("space", nativeId)).setRevisionId("s1").setObservedAt(READ_AT)
                .setPayload(Any.pack(Timestamp.getDefaultInstance())).build());
    }

    private static ExtractEvent deletedSpace(String nativeId) {
        return ExtractEvent.newBuilder().setChange(Change.newBuilder().setChangeId("d-" + nativeId)
                .setOperation(ChangeOperation.CHANGE_OPERATION_DELETE).setSource(ChangeSource.CHANGE_SOURCE_EVENT)
                .setOccurredAt(READ_AT).setEntity(Entity.newBuilder().setRef(ref("space", nativeId)))).build();
    }

    /** The marker of a space's sweep with its cursor (none when empty) and the kinds it listed in full. */
    private static ExtractEvent marker(String space, String cursor, String... kinds) {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setScope(ref("space", space))
                .setCursor(cursor).setStartedAt(READ_AT).addAllEnumeratedKinds(Arrays.asList(kinds))).build();
    }

    private static ScopeCursor cursor(String space, String cursor) {
        return ScopeCursor.newBuilder().setScope(ref("space", space)).setCursor(cursor).build();
    }

    private static ExtractEvent passCompleted(boolean full, ScopeCursor... cursors) {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder().setFull(full)
                .addAllCursors(Arrays.asList(cursors))).build();
    }

    private static StartExtractRequest.Builder extract() {
        return StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION);
    }

    private static StartWatchRequest.Builder watch() {
        return StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION);
    }

    /** Runs an Extract run over the frames to its end, as {@link #ended} reads it. */
    private Run run(StartExtractRequest.Builder request, ExtractEvent... frames) {
        connector.extractFrames = Arrays.asList(frames);
        return ended(core.stub.startExtract(request.build()).getRun().getRunId());
    }

    /** Waits for a run's terminal frame, which reports the cursors and counts of the run, and reads the run. */
    private Run ended(String runId) {
        List<WatchRunResponse> log = log(runId);
        Run run = current(runId);
        ExtractCompleted last = log.getLast().getCompleted();
        assertThat(last.getState()).isEqualTo(run.getState());
        assertThat(last.getCursorsList()).isEqualTo(run.getCursorsList());
        assertThat(last.getReconciled()).isEqualTo(run.getReconciled());
        return run;
    }

    private List<WatchRunResponse> log(String runId) {
        List<WatchRunResponse> log = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(log::add);
        return log;
    }

    private Run current(String runId) {
        return core.stub.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    /** Reads the run until it matches, for up to ten seconds. */
    private Run until(String runId, Predicate<Run> done) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        Run run = current(runId);
        while (!done.test(run) && System.nanoTime() < deadline) {
            Thread.sleep(20);
            run = current(runId);
        }
        assertThat(done).as("run %s reached the expected state: %s", runId, run).accepts(run);
        return run;
    }

    /** The cursors the {@code number}th WatchChanges opened from, waiting for up to ten seconds until it did. */
    private List<ScopeCursor> openedFrom(int number) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            List<WatchOpen> opens = connector.calls.stream().filter(WatchOpen.class::isInstance)
                    .map(WatchOpen.class::cast).toList();
            if (opens.size() >= number) {
                return opens.get(number - 1).getSinceList();
            }
            Thread.sleep(20);
        }
        throw new AssertionError("fewer than " + number + " WatchChanges opens: " + connector.calls);
    }

    private List<ScopeCursor> extractedFrom() {
        return ((ExtractRequest) connector.calls.getLast()).getSinceList();
    }

    private List<ScopeCursor> checkpoint() {
        return core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getCheckpoint().getCursorsList();
    }

    private boolean deleted(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref(kind, nativeId)).build()).getAsset()
                .hasDeletedAt();
    }

    private Run cancel(String runId) {
        return core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    /** The reconciles and checkpoint merges made since the last seed, in order. */
    private List<String> endings() {
        return core.ledgerWrites.stream().filter(name -> name.startsWith("Reconcile") || name.equals("PutCheckpoint"))
                .toList();
    }

    /** Spaces S1 (pages P1 to P3) and S2 (pages P8 and P9) as an earlier pass recorded them, with these cursors. */
    private void seed(ScopeCursor... cursors) {
        run(extract(), space("S1"), space("S2"), pageIn("S1", "P1"), pageIn("S1", "P2"), pageIn("S1", "P3"),
                pageIn("S2", "P8"), pageIn("S2", "P9"), passCompleted(false, cursors));
        core.ledgerWrites.clear();
    }

    @Test
    void aFailedExtractKeepsWhatItFinishedAndAResumeGoesOnFromThere() {
        seed();
        connector.extractFailure = Status.UNAVAILABLE.withDescription("site down");

        Run failed = run(extract().setReconcile(true), pageIn("S1", "P1"), ExtractEvent.newBuilder()
                .setEntityError(EntityError.newBuilder().setRef(ref("page", "P3")).setStatus(com.google.rpc.Status
                        .newBuilder().setCode(Code.PERMISSION_DENIED_VALUE))).build(),
                marker("S1", "a1", "page"), pageIn("S2", "P8"));

        assertThat(failed.getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(checkpoint()).containsExactly(cursor("S1", "a1"));
        assertThat(failed.getCursorsList()).containsExactly(cursor("S1", "a1"));
        assertThat(failed.getCheckpointStored()).isFalse();
        assertThat(failed.getReconciled()).isEqualTo(1);
        assertThat(deleted("page", "P2")).isTrue();
        assertThat(deleted("page", "P1")).isFalse();
        assertThat(deleted("page", "P3")).as("failed to read").isFalse();
        assertThat(deleted("page", "P9")).as("in the scope that was not finished").isFalse();

        connector.extractFailure = null;
        Run resumed = run(extract().setResume(true).setReconcile(true), pageIn("S2", "P8"),
                marker("S1", "a2"), marker("S2", "b1", "page"), passCompleted(false));

        assertThat(extractedFrom()).containsExactly(cursor("S1", "a1"));
        assertThat(resumed.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(resumed.getCheckpointStored()).isTrue();
        assertThat(deleted("page", "P9")).isTrue();
        assertThat(checkpoint()).containsExactly(cursor("S1", "a2"), cursor("S2", "b1"));
    }

    @Test
    void aCancelledExtractKeepsTheCursorOfTheScopeItFinished() throws Exception {
        connector.extractFrames = Arrays.asList(pageIn("S1", "P1"), marker("S1", "a1", "page"),
                pageIn("S2", "P8"), null);
        String run = core.stub.startExtract(extract().build()).getRun().getRunId();
        until(run, reading -> reading.getEntityCountsOrDefault("page", 0) == 2);

        assertThat(cancel(run).getState()).isEqualTo(RunState.RUN_STATE_CANCELLED);

        assertThat(checkpoint()).containsExactly(cursor("S1", "a1"));
        assertThat(ended(run).getCursorsList()).containsExactly(cursor("S1", "a1"));
        assertThat(current(run).getCheckpointStored()).isFalse();
    }

    @Test
    void eachMarkerIsReconciledOnceBeforeItsCursorAndTheLastFrameReplacesTheMarkersCursor() {
        seed();

        Run done = run(extract().setReconcile(true), pageIn("S1", "P1"), marker("S1", "a1", "page"),
                pageIn("S2", "P8"), marker("S2", "", "page"), passCompleted(true, cursor("S1", "a2"),
                        cursor("S2", "b1")));

        assertThat(endings()).containsExactly("ReconcileScope", "PutCheckpoint", "ReconcileScope", "PutCheckpoint");
        assertThat(done.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(done.getReconciled()).as("P2, P3 and P9").isEqualTo(3);
        assertThat(done.getCursorsList()).containsExactly(cursor("S1", "a2"), cursor("S2", "b1"));
        assertThat(checkpoint()).containsExactly(cursor("S1", "a2"), cursor("S2", "b1"));
    }

    @Test
    void aReconcileThatFailsAtAMarkerFailsTheRunAndStoresNoCursor() {
        seed(cursor("S1", "a0"));
        core.failingLedgerWrite = "ReconcileScope";

        Run failed = run(extract().setReconcile(true), pageIn("S1", "P1"), marker("S1", "a1", "page"),
                passCompleted(true, cursor("S1", "a2")));

        assertThat(failed.getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(failed.getError().getMessage()).contains("ledger refused");
        assertThat(failed.getCursorsList()).isEmpty();
        assertThat(endings()).containsExactly("ReconcileScope");
        assertThat(checkpoint()).containsExactly(cursor("S1", "a0"));
    }

    @Test
    void aMarkerIsReconciledWhenItsScopeWasReweptAndLaterByTheRunsIdWhenNoReconcileWasAsked() {
        seed();
        ScopeCompleted reswept = marker("S2", "b1", "page").getScopeCompleted().toBuilder().setReswept(true).build();
        connector.extractFailure = Status.INTERNAL.withDescription("bug");

        Run failed = run(extract(), pageIn("S1", "P1"), marker("S1", "a1", "page"), pageIn("S2", "P8"),
                ExtractEvent.newBuilder().setScopeCompleted(reswept).build());

        assertThat(failed.getReconciled()).as("P9").isEqualTo(1);
        assertThat(deleted("page", "P9")).isTrue();
        assertThat(deleted("page", "P2")).isFalse();
        assertThat(checkpoint()).containsExactly(cursor("S1", "a1"), cursor("S2", "b1"));
        assertThat(core.stub.reconcileEntityScope(ReconcileEntityScopeRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).setRunId(failed.getRunId()).setScope(ref("space", "S1"))
                .build()).getDeleted()).as("P2 and P3").isEqualTo(2);
    }

    @Test
    void aResumeOverOneScopeIsSentEveryStoredCursorOfTheConnection() {
        ScopeCursor wide = ScopeCursor.newBuilder().setCursor("w1").build();
        seed(wide, cursor("S1", "a1"), cursor("S2", "b1"));

        Run resumed = run(extract().addScope(ref("space", "S1")).setResume(true), marker("S1", "a2"),
                passCompleted(false));

        assertThat(resumed.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(extractedFrom()).containsExactlyInAnyOrder(wide, cursor("S1", "a1"), cursor("S2", "b1"));
        assertThat(checkpoint()).containsExactlyInAnyOrder(wide, cursor("S1", "a2"), cursor("S2", "b1"));
    }

    @Test
    void aWatchOverOneScopeOpensFromEveryStoredCursorOfTheConnection() throws Exception {
        seed(cursor("S1", "a1"), cursor("S2", "b1"));
        connector.watchScripts.add(waiting());

        String runId = startWatch(watch().addScope(ref("space", "S1")).setResume(true));

        assertThat(openedFrom(1)).containsExactlyInAnyOrder(cursor("S1", "a1"), cursor("S2", "b1"));
        cancel(runId);
    }

    @Test
    void theCursorOfTheConnectionLevelMarkerIsConnectionWide() {
        ExtractEvent marker = ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                .setCursor("w1").addEnumeratedKinds("space")).build();
        seed(cursor("S1", "a0"));
        connector.extractFailure = Status.INTERNAL.withDescription("bug");

        Run failed = run(extract().setReconcile(true), space("S1"), marker);

        assertThat(failed.getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(deleted("space", "S2")).isTrue();
        assertThat(checkpoint()).containsExactly(ScopeCursor.newBuilder().setCursor("w1").build(),
                cursor("S1", "a0"));
    }

    /** Stores cursors as a pass that begins now ends. */
    private void store(ScopeCursor... cursors) {
        long begin = core.ledgerWrite.beginPass(BeginPassRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).setRunId("run-left").build()).getPosition();
        core.ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder().setBeginPosition(begin)
                .setCheckpoint(Checkpoint.newBuilder().setConnectionId(CoreFixture.CONNECTION).setRunId("run-left")
                        .addAllCursors(Arrays.asList(cursors))).build());
    }

    /** Leaves an Extract run RUNNING that had finished S1, starts it again and reads the cursors it opens from. */
    private List<ScopeCursor> startedAgainFrom(String runId, StartExtractRequest.Builder request) {
        connector.extractFrames = List.of(passCompleted(false));
        core.runs.put(Run.newBuilder().setRunId(runId).setConnectionId(CoreFixture.CONNECTION)
                .setKind(RunKind.RUN_KIND_EXTRACT).setState(RunState.RUN_STATE_RUNNING).setRequest(request)
                .addCursors(cursor("S1", "a1")).setReconciled(4).setStartedAt(READ_AT).build());

        core.service.resumeRuns();
        Run done = ended(runId);

        assertThat(done.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(done.getReconciled()).as("what it reconciled before it was stopped").isEqualTo(4);
        assertThat(done.getCursorsList()).containsExactly(cursor("S1", "a1"));
        return extractedFrom();
    }

    @Test
    void anExtractStartedAgainReadsOnlyTheScopesItHadNotFinishedAsItsRequestSays() {
        store(cursor("S1", "a1"), cursor("S2", "b0"));

        assertThat(startedAgainFrom("run-full", extract())).as("a full pass").containsExactly(cursor("S1", "a1"));
        assertThat(startedAgainFrom("run-resume", extract().setResume(true))).containsExactly(cursor("S1", "a1"),
                cursor("S2", "b0"));
        assertThat(startedAgainFrom("run-since", extract().addSince(cursor("S1", "x1"))
                .addSince(cursor("S2", "x2")))).containsExactly(cursor("S1", "a1"), cursor("S2", "x2"));
    }

    @Test
    void anExtractStartedAgainReadsAFinishedScopeInFullWhenItsRowWasDeletedSince() {
        seed();
        store(cursor("S1", "a1"), cursor("S2", "b0"));
        core.ledgerWrite.deleteAsset(DeleteAssetRequest.newBuilder().setRef(ref("space", "S1")).setRunId("run-x")
                .build()).forEachRemaining(row -> { });

        assertThat(startedAgainFrom("run-since", extract().addSince(cursor("S1", "x1"))
                .addSince(cursor("S2", "x2")))).containsExactly(cursor("S2", "x2"));
    }

    private static StatusRuntimeException down() {
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Code.UNAVAILABLE_VALUE).setMessage("down").addDetails(Any.pack(RetryInfo.newBuilder()
                        .setRetryDelay(Duration.newBuilder().setNanos(20_000_000)).build())).build());
    }

    private static WritingConnector.WatchScript failing(StatusRuntimeException failure, ExtractEvent... frames) {
        return new WritingConnector.WatchScript(List.of(frames), failure);
    }

    /** A stream that sends the frames, then waits until it is cancelled. */
    private static WritingConnector.WatchScript waiting(ExtractEvent... frames) {
        List<ExtractEvent> all = new ArrayList<>(Arrays.asList(frames));
        all.add(null);
        return new WritingConnector.WatchScript(all, null);
    }

    private String startWatch(StartWatchRequest.Builder request) {
        return core.stub.startWatch(request.build()).getRun().getRunId();
    }

    private List<PassRecorded> passes(String runId) {
        return log(runId).stream().filter(WatchRunResponse::hasPassRecorded).map(WatchRunResponse::getPassRecorded)
                .toList();
    }

    @Test
    void aWatchThatFailsInItsFirstPassGoesOnFromTheScopesItFinishedAndReadsTheOthersInFull() throws Exception {
        seed(cursor("S2", "b0"));
        connector.watchScripts.add(failing(down(), pageIn("S1", "P1"), pageIn("S1", "P3"),
                marker("S1", "a1", "page"), pageIn("S2", "P8")));
        connector.watchScripts.add(waiting(marker("S1", "a2"), pageIn("S2", "P8"), marker("S2", "b1", "page"),
                passCompleted(false, cursor("S1", "a3")), pageIn("S1", "P4"), marker("S1", "a4")));

        String run = startWatch(watch().setReconcile(true));

        assertThat(openedFrom(1)).isEmpty();
        assertThat(openedFrom(2)).containsExactly(cursor("S1", "a1"));
        Run running = until(run, reading -> reading.getCursorsList().contains(cursor("S1", "a4")));
        assertThat(running.getPasses()).isEqualTo(1);
        assertThat(running.getReconciled()).as("P2 in the pass that failed, P9 in the one recorded").isEqualTo(2);
        assertThat(running.getCursorsList()).containsExactly(cursor("S1", "a4"), cursor("S2", "b1"));
        assertThat(checkpoint()).containsExactly(cursor("S1", "a4"), cursor("S2", "b1"));
        assertThat(deleted("page", "P2")).isTrue();
        assertThat(deleted("page", "P9")).isTrue();
        assertThat(deleted("page", "P3")).isFalse();
        cancel(run);
        PassRecorded pass = passes(run).getFirst();
        assertThat(pass.getCursorsList()).containsExactly(cursor("S1", "a3"), cursor("S2", "b1"));
        assertThat(pass.getReconciled()).isEqualTo(1);
    }

    @Test
    void aCancelledWatchKeepsTheCursorOfAScopeItFinishedAndAResumeOpensFromIt() throws Exception {
        connector.watchScripts.add(waiting(pageIn("S1", "P1"), marker("S1", "a1", "page"), pageIn("S2", "P8")));
        String run = startWatch(watch());
        until(run, reading -> reading.getEntityCountsOrDefault("page", 0) == 2);

        assertThat(cancel(run).getState()).isEqualTo(RunState.RUN_STATE_CANCELLED);

        assertThat(checkpoint()).containsExactly(cursor("S1", "a1"));
        assertThat(ended(run).getCursorsList()).containsExactly(cursor("S1", "a1"));
        startWatch(watch().setResume(true));
        assertThat(openedFrom(2)).containsExactly(cursor("S1", "a1"));
    }

    @Test
    void aReconcileThatFailsAtAMarkerFailsTheWatchAndStoresNoCursor() throws Exception {
        seed();
        core.failingLedgerWrite = "ReconcileScope";
        connector.watchScripts.add(waiting(pageIn("S1", "P1"), marker("S1", "a1", "page")));

        String run = startWatch(watch().setReconcile(true));

        assertThat(ended(run).getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(endings()).containsExactly("ReconcileScope");
        assertThat(checkpoint()).isEmpty();
    }

    @Test
    void aScopeWhoseRowWasDeletedDuringThePassIsLeftOutAtItsMarkerAndOpensTheStreamAgain() throws Exception {
        connector.watchScripts.add(waiting(space("S1"), deletedSpace("S1"), space("S1"), marker("S1", "a1")));
        connector.watchScripts.add(waiting());

        String run = startWatch(watch());

        assertThat(openedFrom(2)).isEmpty();
        assertThat(checkpoint()).isEmpty();
        assertThat(current(run).getCursorsList()).isEmpty();
        assertThat(current(run).getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
    }

    @Test
    void aScopeDeletedAfterItsMarkerOpensTheStreamAgainWithoutItsCursor() throws Exception {
        connector.watchScripts.add(waiting(space("S1"), marker("S1", "a1"), space("S2"), marker("S2", "b1"),
                deletedSpace("S1")));
        connector.watchScripts.add(waiting());

        String run = startWatch(watch().addSince(cursor("S3", "x3")));

        assertThat(openedFrom(2)).containsExactlyInAnyOrder(cursor("S2", "b1"), cursor("S3", "x3"));
        assertThat(checkpoint()).containsExactly(cursor("S2", "b1"));
        assertThat(current(run).getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
    }

    @Test
    void aMarkerThatOnlyAFullPassReconcilesWaitsForTheEndOfThePass() throws Exception {
        seed();
        connector.watchScripts.add(failing(down(), pageIn("S1", "P1"), marker("S1", "a1", "page"),
                marker("S2", "b1")));
        connector.watchScripts.add(waiting(pageIn("S1", "P1"), marker("S1", "a2", "page"), marker("S2", "b2"),
                passCompleted(true), pageIn("S2", "P8"), marker("S2", "b3", "page"), passCompleted(false)));

        String run = startWatch(watch().setFullPassInterval(Duration.newBuilder().setSeconds(3600)));

        assertThat(openedFrom(2)).as("S1 listed kinds and its pass did not end").containsExactly(cursor("S2", "b1"));
        until(run, reading -> reading.getPasses() == 2);
        assertThat(checkpoint()).containsExactly(cursor("S1", "a2"), cursor("S2", "b3"));
        assertThat(endings()).as("S2 at its first two markers, S1 after the full pass, S2 after the other")
                .containsExactly("PutCheckpoint", "PutCheckpoint", "ReconcileScope", "PutCheckpoint",
                        "PutCheckpoint");
        assertThat(deleted("page", "P2")).isTrue();
        assertThat(deleted("page", "P9")).isFalse();
        cancel(run);
        assertThat(passes(run)).extracting(PassRecorded::getReconciled).containsExactly(2, 0);
        assertThat(passes(run).getFirst().getCursorsList()).containsExactlyInAnyOrder(cursor("S1", "a2"),
                cursor("S2", "b2"));
    }

    @Test
    void aResweptMarkerOfAWatchThatReconcilesItsFullPassesIsReconciledAndItsCursorMergedAtTheMarker()
            throws Exception {
        seed();
        ScopeCompleted reswept = marker("S1", "a1", "page").getScopeCompleted().toBuilder().setReswept(true).build();
        connector.watchScripts.add(failing(down(), pageIn("S1", "P1"), pageIn("S1", "P3"),
                ExtractEvent.newBuilder().setScopeCompleted(reswept).build(), pageIn("S2", "P8")));
        connector.watchScripts.add(waiting());

        String run = startWatch(watch().setFullPassInterval(Duration.newBuilder().setSeconds(3600)));

        assertThat(openedFrom(2)).containsExactly(cursor("S1", "a1"));
        assertThat(endings()).containsExactly("ReconcileScope", "PutCheckpoint");
        assertThat(checkpoint()).containsExactly(cursor("S1", "a1"));
        assertThat(deleted("page", "P2")).isTrue();
        assertThat(deleted("page", "P9")).isFalse();
        cancel(run);
    }
}
