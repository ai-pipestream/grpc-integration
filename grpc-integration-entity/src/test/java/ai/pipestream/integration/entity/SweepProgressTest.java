package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ReconcileEntityScopeRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WatchRunRequest;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Sweeps that are cut short and go on, in Extract and watch runs over a real
 * catalog and ledger: their progress is kept in the checkpoint, the next
 * stream is sent it, and the marker of the whole sweep deletes what no
 * stream of it saw and nothing an earlier one did.
 */
class SweepProgressTest {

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

    private static ExtractEvent space(String nativeId) {
        return ExtractEvent.newBuilder().setChange(upsert(nativeId, Entity.newBuilder().setRef(ref("space", nativeId))
                .setRevisionId("s1").setObservedAt(READ_AT).setPayload(Any.pack(Timestamp.getDefaultInstance()))
                .build())).build();
    }

    /** A page of space S1. */
    private static ExtractEvent change(String nativeId) {
        return ExtractEvent.newBuilder().setChange(upsert(nativeId, page(nativeId, "v1", 1))).build();
    }

    private static ExtractEvent progress(String cursor) {
        return ExtractEvent.newBuilder().setScopeProgress(ScopeProgress.newBuilder().setScope(ref("space", "S1"))
                .setCursor(cursor)).build();
    }

    /** The marker of a sweep of S1 that listed its pages in full. */
    private static ExtractEvent marker(String cursor) {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setScope(ref("space", "S1"))
                .setCursor(cursor).setStartedAt(READ_AT).addEnumeratedKinds("page")).build();
    }

    private static ExtractEvent passCompleted(ScopeCursor... cursors) {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                .addAllCursors(Arrays.asList(cursors))).build();
    }

    /** The entry of S1 with a cursor alone. */
    private static ScopeCursor cursor(String cursor) {
        return ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor(cursor).build();
    }

    private static ScopeCursor sweeping(ScopeCursor entry, String progress, long begin) {
        return entry.toBuilder().setSweepCursor(progress).setSweepBeginPosition(begin).build();
    }

    private static StartExtractRequest.Builder extract() {
        return StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION).setReconcile(true);
    }

    /** Runs an Extract run over the frames to its end; it fails after them unless the last ends the pass. */
    private Run run(StartExtractRequest.Builder request, ExtractEvent... frames) {
        connector.extractFrames = List.of(frames);
        connector.extractFailure = frames[frames.length - 1].hasPassCompleted() ? null : Status.UNAVAILABLE;
        return ended(core.stub.startExtract(request.build()).getRun().getRunId());
    }

    private Run ended(String runId) {
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(frame -> { });
        return current(runId);
    }

    private Run current(String runId) {
        return core.stub.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    private List<ScopeCursor> extractedFrom() {
        return ((ExtractRequest) connector.calls.getLast()).getSinceList();
    }

    private List<ScopeCursor> openedFrom(int number) {
        return connector.calls.stream().filter(WatchOpen.class::isInstance).map(WatchOpen.class::cast).toList()
                .get(number - 1).getSinceList();
    }

    private List<ScopeCursor> checkpoint() {
        return core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getCheckpoint().getCursorsList();
    }

    /** The live pages. */
    private List<String> pages() {
        return core.ledger.listAssets(ListAssetsRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION).build())
                .getAssetsList().stream().filter(row -> row.getRef().getKind().equals("page") && !row.hasDeletedAt())
                .map(row -> row.getRef().getNativeId()).toList();
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    /** Space S1 with the pages P1 to P4, as an earlier pass recorded them. */
    private void seed(ScopeCursor... cursors) {
        run(extract().setReconcile(false), space("S1"), change("P1"), change("P2"), change("P3"), change("P4"),
                passCompleted(cursors));
    }

    @Test
    void aResumeGoesOnWithASweepThatWasCutShortAndDeletesOnlyWhatNoStreamOfItSaw() {
        seed(cursor("a0"));

        Run cut = run(extract(), change("P1"), progress("page-1"), change("P2"), progress("page-2"));
        long begin = cut.getBeginPosition();

        assertThat(cut.getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        assertThat(checkpoint()).containsExactly(sweeping(cursor("a0"), "page-2", begin));

        Run again = run(extract().setResume(true), change("P3"), progress("page-3"));

        assertThat(extractedFrom()).containsExactly(sweeping(cursor("a0"), "page-2", begin));
        assertThat(again.getBeginPosition()).isGreaterThan(begin);
        assertThat(checkpoint()).containsExactly(sweeping(cursor("a0"), "page-3", begin));

        Run done = run(extract().setResume(true), marker("a1"), passCompleted());

        assertThat(done.getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(done.getReconciled()).isEqualTo(1);
        assertThat(pages()).as("P4 is gone").containsExactlyInAnyOrder("P1", "P2", "P3");
        assertThat(checkpoint()).containsExactly(cursor("a1"));
    }

    @Test
    void aReconcileAskedForLaterGoesByWhereTheSweepBegan() {
        seed();
        run(extract().setReconcile(false), change("P1"), progress("page-1"));
        Run done = run(extract().setReconcile(false).setResume(true), change("P2"), marker("a1"), passCompleted());

        assertThat(core.stub.reconcileEntityScope(ReconcileEntityScopeRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).setRunId(done.getRunId()).setScope(ref("space", "S1"))
                .build()).getDeleted()).isEqualTo(2);
        assertThat(pages()).containsExactlyInAnyOrder("P1", "P2");
    }

    @Test
    void theCursorOfASweepThatWentOnMayComeWithTheEndOfThePass() {
        seed();
        run(extract(), change("P1"), progress("page-1"));

        run(extract().setResume(true), change("P2"), marker(""), passCompleted(cursor("a1")));

        assertThat(pages()).containsExactlyInAnyOrder("P1", "P2");
        assertThat(checkpoint()).containsExactly(cursor("a1"));
    }

    @Test
    void aMarkerThatCarriesNothingRemovesTheProgress() {
        run(extract(), space("S1"), change("P1"), progress("page-1"));
        assertThat(checkpoint()).hasSize(1);

        run(extract().setResume(true), marker(""), passCompleted());

        assertThat(checkpoint()).isEmpty();
    }

    /** Leaves an Extract run RUNNING, as a core that stopped does, and starts it again. */
    private void startedAgain(Run cut, StartExtractRequest request, ExtractEvent... frames)
            throws InterruptedException {
        connector.extractFrames = List.of(frames);
        connector.extractFailure = null;
        core.runs.put(Run.newBuilder().setRunId(cut.getRunId()).setConnectionId(CoreFixture.CONNECTION)
                .setKind(RunKind.RUN_KIND_EXTRACT).setState(RunState.RUN_STATE_RUNNING).setRequest(request)
                .setStartedAt(READ_AT).build());
        core.service.resumeRuns();
        await(() -> current(cut.getRunId()).getState() == RunState.RUN_STATE_COMPLETED);
    }

    @Test
    void aFullRunThatIsStartedAgainGoesOnWithItsOwnSweepAndNotWithAnOlderOne() throws Exception {
        seed(cursor("a0"));
        run(extract(), change("P4"), progress("old"));

        Run cut = run(extract(), change("P1"));
        assertThat(extractedFrom()).as("a full pass").isEmpty();
        startedAgain(cut, extract().build(), change("P1"), passCompleted());
        assertThat(extractedFrom()).as("the run stored no progress").isEmpty();

        cut = run(extract(), change("P1"), progress("own"));
        startedAgain(cut, extract().build(), change("P2"), change("P3"), marker("a1"), passCompleted());

        assertThat(extractedFrom()).as("without the cursor its request did not ask for")
                .containsExactly(sweeping(cursor(""), "own", cut.getBeginPosition()));
        assertThat(pages()).containsExactlyInAnyOrder("P1", "P2", "P3");
        assertThat(checkpoint()).containsExactly(cursor("a1"));
    }

    @Test
    void aSweepCursorOfTheRequestCountsOnlyWhileTheCheckpointHoldsIt() {
        seed();
        long begin = run(extract(), change("P1"), progress("page-1")).getBeginPosition();

        run(extract().addSince(sweeping(cursor("a0"), "page-0", begin + 1000)), passCompleted());
        assertThat(extractedFrom()).containsExactly(cursor("a0"));

        run(extract().addSince(sweeping(cursor("a0"), "page-1", begin + 1000)), change("P2"), marker("a1"),
                passCompleted());
        assertThat(extractedFrom()).containsExactly(sweeping(cursor("a0"), "page-1", begin));
        assertThat(pages()).containsExactlyInAnyOrder("P1", "P2");
    }

    @Test
    void theProgressOfADeletedScopeIsGoneAndASweepThatBeganBeforeStoresNone() {
        seed();
        run(extract(), change("P1"), progress("page-1"));
        core.ledgerWrite.deleteAsset(DeleteAssetRequest.newBuilder().setRef(ref("space", "S1")).setRunId("x")
                .build()).forEachRemaining(row -> { });

        run(extract().setResume(true), space("S1"), change("P1"), passCompleted());

        assertThat(extractedFrom()).isEmpty();
        assertThat(checkpoint()).isEmpty();
    }

    private static WritingConnector.WatchScript stream(ExtractEvent... frames) {
        List<ExtractEvent> all = new ArrayList<>(Arrays.asList(frames));
        all.add(null);
        return new WritingConnector.WatchScript(all, null);
    }

    @Test
    void aWatchGoesOnWithTheSweepItsStreamBrokeInAndItsNextPassReconcilesByItsOwnPosition() throws Exception {
        seed();
        connector.watchScripts.add(new WritingConnector.WatchScript(List.of(change("P1"), change("P2"),
                progress("page-2")), Status.UNAVAILABLE.asRuntimeException()));
        connector.watchScripts.add(stream(change("P3"), marker("a1"), passCompleted(), change("P1"), change("P3"),
                marker("a2"), passCompleted()));

        String run = core.stub.startWatch(StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .setReconcile(true).build()).getRun().getRunId();
        await(() -> current(run).getPasses() == 2);

        assertThat(openedFrom(1)).isEmpty();
        assertThat(openedFrom(2)).hasSize(1);
        assertThat(openedFrom(2).getFirst().getSweepCursor()).isEqualTo("page-2");
        assertThat(current(run).getReconciled()).as("P4 in the first pass, P2 in the second").isEqualTo(2);
        assertThat(pages()).containsExactlyInAnyOrder("P1", "P3");
        assertThat(core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref("page", "P4")).build()).getAsset()
                .getRunId()).isEqualTo(run + "-pass-1");
        assertThat(checkpoint()).containsExactly(cursor("a2"));
        core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(run).build());
    }

    @Test
    void aWatchOpensAgainWithoutTheProgressOfAScopeDeletedDuringItsSweep() throws Exception {
        seed();
        connector.watchScripts.add(stream(change("P1"), progress("page-1")));
        connector.watchScripts.add(stream());
        String run = core.stub.startWatch(StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getRun().getRunId();
        await(() -> !checkpoint().isEmpty());

        core.ledgerWrite.deleteAsset(DeleteAssetRequest.newBuilder().setRef(ref("space", "S1")).setRunId("x")
                .build()).forEachRemaining(row -> { });
        await(() -> connector.calls.stream().filter(WatchOpen.class::isInstance).count() == 2);

        assertThat(openedFrom(2)).isEmpty();
        assertThat(checkpoint()).isEmpty();
        core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(run).build());
    }
}
