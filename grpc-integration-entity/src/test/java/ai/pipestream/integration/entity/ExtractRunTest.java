package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.ListRunsRequest;
import ai.pipestream.integration.v1.ListRunsResponse;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Extract runs over a real catalog and ledger and a fake connector. */
class ExtractRunTest {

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

    private static ExtractEvent marker(String scope, String... kinds) {
        ScopeCompleted.Builder marker = ScopeCompleted.newBuilder().addAllEnumeratedKinds(Arrays.asList(kinds))
                .setStartedAt(WritingConnector.READ_AT);
        if (scope != null) {
            marker.setScope(ref("space", scope));
        }
        return ExtractEvent.newBuilder().setScopeCompleted(marker).build();
    }

    private static ExtractEvent passCompleted(String cursor) {
        return ExtractEvent.newBuilder().setPassCompleted(PassCompleted.newBuilder()
                .addCursors(ScopeCursor.newBuilder().setScope(ref("space", "S1")).setCursor(cursor))).build();
    }

    private static StartExtractRequest.Builder request() {
        return StartExtractRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION);
    }

    private Run startRun(StartExtractRequest request) {
        return core.stub.startExtract(request).getRun();
    }

    /** Follows a run's log to its terminal frame. */
    private List<WatchRunResponse> follow(String runId, long after) {
        List<WatchRunResponse> frames = new ArrayList<>();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .setAfterSequence(after).build()).forEachRemaining(frames::add);
        return frames;
    }

    private Run run(String runId) {
        return core.stub.getRun(GetRunRequest.newBuilder().setRunId(runId).build()).getRun();
    }

    private Asset row(String kind, String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref(kind, nativeId)).build()).getAsset();
    }

    private List<ScopeCursor> checkpoint() {
        return core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getCheckpoint().getCursorsList();
    }

    private ExtractRequest lastExtract() {
        return (ExtractRequest) connector.calls.getLast();
    }

    @Test
    void aRunRecordsItsPassAndStoresTheCheckpoint() {
        connector.extractFrames = List.of(change(space("S1")), change(page("P1", "v1", 1)),
                change(page("P2", "v1", 2)), marker("S1", "page"), marker(null, "space"), passCompleted("c1"));

        Run started = startRun(request().addKinds("page").addKinds("space")
                .setOptions(Any.pack(Duration.newBuilder().setSeconds(1).build())).build());
        List<WatchRunResponse> frames = follow(started.getRunId(), 0);

        assertThat(started.getState()).isEqualTo(RunState.RUN_STATE_RUNNING);
        assertThat(started.getKind()).isEqualTo(RunKind.RUN_KIND_EXTRACT);
        assertThat(frames).extracting(WatchRunResponse::getSequence).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L);
        assertThat(frames.get(1).getConnector().getChange().getRowVersion()).isPositive();
        WatchRunResponse last = frames.getLast();
        assertThat(last.getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(last.getCompleted().getCheckpointStored()).isTrue();
        Run done = run(started.getRunId());
        assertThat(done.getEntityCountsMap()).containsEntry("space", 1L).containsEntry("page", 2L);
        assertThat(done.getBeginPosition()).isPositive();
        assertThat(done.getLastSequence()).isEqualTo(7);
        assertThat(done.getMergedEntries()).isEqualTo(1);
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c1");
        assertThat(row("page", "P2").getRunId()).isEqualTo(started.getRunId());
        ExtractRequest sent = lastExtract();
        assertThat(sent.getRunId()).isEqualTo(started.getRunId());
        assertThat(sent.getSinceList()).isEmpty();
        assertThat(sent.getKindsList()).containsExactly("page", "space");
        assertThat(sent.getOptions()).isEqualTo(started.getRequest().getOptions());
    }

    @Test
    void aResumedRunStartsFromTheCheckpointAndReconcilesWhatItListedInFull() {
        connector.extractFrames = List.of(change(space("S1")), change(page("P1", "v1", 1)),
                change(page("P2", "v1", 2)), marker("S1", "page"), marker(null, "space"), passCompleted("c1"));
        follow(startRun(request().build()).getRunId(), 0);
        connector.extractFrames = List.of(change(space("S1")), change(page("P1", "v1", 1)), marker("S1", "page"),
                marker(null, "space"), passCompleted("c2"));

        Run second = startRun(request().setResume(true).setReconcile(true).build());
        follow(second.getRunId(), 0);

        assertThat(lastExtract().getSinceList()).extracting(ScopeCursor::getCursor).containsExactly("c1");
        assertThat(run(second.getRunId()).getReconciled()).isEqualTo(1);
        assertThat(row("page", "P2").getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row("page", "P1").getStatus()).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c2");
    }

    @Test
    void anEntityErrorOrARefusedEntityIsCountedAndKeepsItsRowFromReconcile() {
        connector.extractFrames = List.of(change(page("P1", "v1", 1)), change(page("P2", "v1", 2)),
                marker("S1", "page"), passCompleted("c1"));
        follow(startRun(request().build()).getRunId(), 0);
        connector.extractFrames = List.of(change(page("P1", "v1", 1).toBuilder().clearScope().build()),
                ExtractEvent.newBuilder().setEntityError(EntityError.newBuilder().setRef(ref("page", "P2"))
                        .setStatus(com.google.rpc.Status.newBuilder().setCode(7).setMessage("denied"))).build(),
                marker("S1", "page"), passCompleted("c2"));

        Run second = startRun(request().setReconcile(true).build());
        List<WatchRunResponse> frames = follow(second.getRunId(), 0);

        assertThat(frames.subList(0, 2)).allSatisfy(frame -> assertThat(frame.getConnector().hasEntityError())
                .isTrue());
        assertThat(run(second.getRunId()).getErrors()).isEqualTo(2);
        assertThat(run(second.getRunId()).getReconciled()).isZero();
        assertThat(row("page", "P1").getStatus()).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(row("page", "P2").getStatus()).isNotEqualTo(AssetStatus.ASSET_STATUS_DELETED);
    }

    @Test
    void aRunOverARunningScopeIsRefusedAndACancelledRunStoresNoCheckpoint() throws Exception {
        connector.extractFrames = Arrays.asList(change(page("P1", "v1", 1)), null);
        Run first = startRun(request().build());

        StatusRuntimeException refused = assertThrows(StatusRuntimeException.class,
                () -> startRun(request().addScope(ref("space", "S1")).build()));
        assertThat(refused.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        assertThat(refused.getMessage()).contains(first.getRunId());

        Run cancelled = core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(first.getRunId()).build())
                .getRun();
        assertThat(cancelled.getState()).isEqualTo(RunState.RUN_STATE_CANCELLED);
        assertThat(cancelled.getCheckpointStored()).isFalse();
        assertThat(follow(first.getRunId(), 0).getLast().getCompleted().getState())
                .isEqualTo(RunState.RUN_STATE_CANCELLED);
        assertThat(checkpoint()).isEmpty();
        connector.extractFrames = List.of(passCompleted("c1"));
        follow(startRun(request().build()).getRunId(), 0);
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c1");
    }

    @Test
    void aRunIsStoredAsEndedAsSoonAsItsTerminalFrameCanBeRead() {
        connector.extractFrames = List.of(change(page("P1", "v1", 1)), passCompleted("c1"));
        List<RunState> withTerminalFrame = new CopyOnWriteArrayList<>();
        core.afterRunStoreCall = (method, store) -> {
            for (Run run : store.all()) {
                if (store.after(run.getRunId(), 0, 10).stream().anyMatch(WatchRunResponse::hasCompleted)) {
                    withTerminalFrame.add(store.get(run.getRunId()).orElseThrow().getState());
                }
            }
        };

        Run run = startRun(request().build());
        follow(run.getRunId(), 0);

        assertThat(run(run.getRunId()).getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(withTerminalFrame).isNotEmpty().containsOnly(RunState.RUN_STATE_COMPLETED);
    }

    @Test
    void aCancelThatMeetsTheEndOfARunEndsItOnce() {
        CountDownLatch goOn = new CountDownLatch(1);
        List<ExtractEvent> frames = List.of(change(page("P1", "v1", 1)), passCompleted("c1"));
        connector.extractFrames = new AbstractList<>() {
            @Override
            public ExtractEvent get(int index) {
                if (index == 1) {
                    awaitLatch(goOn);
                }
                return frames.get(index);
            }

            @Override
            public int size() {
                return frames.size();
            }
        };
        Run run = startRun(request().build());
        CancelRunRequest cancel = CancelRunRequest.newBuilder().setRunId(run.getRunId()).build();
        AtomicBoolean first = new AtomicBoolean(true);
        core.afterRunStoreCall = (method, store) -> {
            // the cancel has read the run; it ends before the cancel goes on
            if (method.equals("get") && first.compareAndSet(true, false)) {
                goOn.countDown();
                follow(run.getRunId(), 0);
                core.stub.cancelRun(cancel);
            }
        };

        Run answered = core.stub.cancelRun(cancel).getRun();

        List<WatchRunResponse> terminal = core.runs.after(run.getRunId(), 0, 10).stream()
                .filter(WatchRunResponse::hasCompleted).toList();
        assertThat(terminal).hasSize(1);
        assertThat(answered.getState()).isEqualTo(terminal.getFirst().getCompleted().getState());
        assertThat(run(run.getRunId()).getState()).isEqualTo(answered.getState());
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aFailedConnectorStreamFailsTheRunAndStoresNoCheckpoint() {
        connector.extractFrames = List.of(change(page("P1", "v1", 1)));
        connector.extractFailure = Status.UNAVAILABLE.withDescription("site down");

        Run run = startRun(request().build());
        WatchRunResponse last = follow(run.getRunId(), 0).getLast();

        assertThat(last.getCompleted().getState()).isEqualTo(RunState.RUN_STATE_FAILED);
        Run failed = run(run.getRunId());
        assertThat(failed.getError().getCode()).isEqualTo(Status.Code.UNAVAILABLE.value());
        assertThat(failed.getError().getMessage()).isEqualTo("site down");
        assertThat(checkpoint()).isEmpty();

        connector.extractFailure = null;
        connector.extractFrames = List.of(change(page("P1", "v1", 1)));
        WatchRunResponse noPass = follow(startRun(request().build()).getRunId(), 0).getLast();
        assertThat(noPass.getCompleted().getState()).isEqualTo(RunState.RUN_STATE_FAILED);
    }

    @Test
    void aWatchResumesAfterTheSequenceItWasGiven() {
        connector.extractFrames = List.of(change(page("P1", "v1", 1)), change(page("P2", "v1", 2)),
                passCompleted("c1"));
        Run run = startRun(request().build());
        List<WatchRunResponse> all = follow(run.getRunId(), 0);

        assertThat(follow(run.getRunId(), 2)).isEqualTo(all.subList(2, all.size()));
        assertThat(core.stub.watchRun(WatchRunRequest.newBuilder().setRunId(run.getRunId()).setLiveOnly(true)
                .build()).hasNext()).isFalse();
    }

    @Test
    void aPrunedLogStartsAtTheOldestFrameKeptAndRefusesAnOlderPosition() throws Exception {
        connector.extractFrames = List.of(change(page("P1", "v1", 1)), change(page("P2", "v1", 2)),
                change(page("P3", "v1", 3)), passCompleted("c1"));
        core.close();
        core = CoreFixture.pruning(connector, 2);

        Run run = startRun(request().build());
        while (run(run.getRunId()).getState() == RunState.RUN_STATE_RUNNING) {
            Thread.sleep(5);
        }

        Run done = run(run.getRunId());
        assertThat(done.getFirstSequence()).isEqualTo(4);
        assertThat(done.getLastSequence()).isEqualTo(5);
        assertThat(follow(run.getRunId(), 0)).extracting(WatchRunResponse::getSequence).containsExactly(4L, 5L);
        assertThat(follow(run.getRunId(), 3)).extracting(WatchRunResponse::getSequence).containsExactly(4L, 5L);
        StatusRuntimeException pruned = assertThrows(StatusRuntimeException.class, () -> follow(run.getRunId(), 2));
        assertThat(pruned.getStatus().getCode()).isEqualTo(Status.Code.OUT_OF_RANGE);
        ErrorInfo info = StatusProto.fromThrowable(pruned).getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getReason()).isEqualTo("RUN_LOG_PRUNED");
        assertThat(info.getMetadataMap()).containsEntry("first_sequence", "4");
    }

    @Test
    void runsAreListedNewestFirstByFilterAndPage() {
        connector.extractFrames = List.of(passCompleted("c1"));
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String id = startRun(request().build()).getRunId();
            follow(id, 0);
            ids.add(id);
        }

        ListRunsResponse first = core.stub.listRuns(ListRunsRequest.newBuilder().setPageSize(2).build());
        ListRunsResponse second = core.stub.listRuns(ListRunsRequest.newBuilder().setPageSize(2)
                .setPageToken(first.getNextPageToken()).build());

        assertThat(first.getRunsList()).extracting(Run::getRunId).containsExactly(ids.get(2), ids.get(1));
        assertThat(second.getRunsList()).extracting(Run::getRunId).containsExactly(ids.get(0));
        assertThat(second.getNextPageToken()).isEmpty();
        assertThat(core.stub.listRuns(ListRunsRequest.newBuilder().setPageSize(Integer.MAX_VALUE)
                .setPageToken(first.getNextPageToken()).build()).getRunsList()).extracting(Run::getRunId)
                .containsExactly(ids.get(0));
        assertThat(core.stub.listRuns(ListRunsRequest.newBuilder().setState(RunState.RUN_STATE_FAILED).build())
                .getRunsList()).isEmpty();
        assertThatThrownBy(() -> run("run-missing")).hasMessageContaining("NOT_FOUND");
    }

    @Test
    void aRunTheStoreHoldsAsRunningRunsItsPassWhenResumed() {
        connector.extractFrames = List.of(change(page("P1", "v1", 1)), passCompleted("c1"));
        Run left = Run.newBuilder().setRunId("run-left").setConnectionId(CoreFixture.CONNECTION)
                .setKind(RunKind.RUN_KIND_EXTRACT).setState(RunState.RUN_STATE_RUNNING)
                .setRequest(request()).setStartedAt(WritingConnector.READ_AT).build();
        core.runs.put(left);

        core.service.resumeRuns();
        WatchRunResponse last = follow("run-left", 0).getLast();

        assertThat(last.getCompleted().getState()).isEqualTo(RunState.RUN_STATE_COMPLETED);
        assertThat(checkpoint()).extracting(ScopeCursor::getCursor).containsExactly("c1");
    }

    @Test
    void aStartThatNamesAnotherConnectionOrAnUndeclaredKindIsRefused() {
        assertThatThrownBy(() -> startRun(request().addScope(ref("space", "S1").toBuilder()
                .setConnectionId("conn-2")).build())).hasMessageContaining("INVALID_ARGUMENT");
        assertThatThrownBy(() -> startRun(request().addKinds("blog").build()))
                .hasMessageContaining("INVALID_ARGUMENT");
        assertThat(connector.calls).isEmpty();
    }
}
