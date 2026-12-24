package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.DeleteAssetRequest;
import ai.pipestream.integration.v1.DeleteAssetResponse;
import ai.pipestream.integration.v1.DeliveryAck;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetCheckpointResponse;
import ai.pipestream.integration.v1.HookResult;
import ai.pipestream.integration.v1.HookRun;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ListAssetRevisionsRequest;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ListAssetsResponse;
import ai.pipestream.integration.v1.ListUndeliveredRequest;
import ai.pipestream.integration.v1.ListUndeliveredResponse;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.PutCheckpointResponse;
import ai.pipestream.integration.v1.PutSweepProgressRequest;
import ai.pipestream.integration.v1.PutSweepProgressResponse;
import ai.pipestream.integration.v1.ReconcileRequest;
import ai.pipestream.integration.v1.ReconcileResponse;
import ai.pipestream.integration.v1.ReconcileScopeRequest;
import ai.pipestream.integration.v1.ReconcileScopeResponse;
import ai.pipestream.integration.v1.RecordAssetRequest;
import ai.pipestream.integration.v1.RecordAssetResponse;
import ai.pipestream.integration.v1.RecordDeliveryRequest;
import ai.pipestream.integration.v1.RecordHookRunRequest;
import ai.pipestream.integration.v1.RecordHookRunResponse;
import ai.pipestream.integration.v1.RecordWriteReceiptRequest;
import ai.pipestream.integration.v1.RecordWriteReceiptResponse;
import ai.pipestream.integration.v1.RefreshAccessRequest;
import ai.pipestream.integration.v1.RefreshAccessResponse;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.SourceGuard;
import ai.pipestream.integration.v1.TakePositionRequest;
import ai.pipestream.integration.v1.WatchRequest;
import ai.pipestream.integration.v1.WatchResponse;
import ai.pipestream.integration.v1.WriteReceipt;
import com.google.rpc.ErrorInfo;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.protobuf.StatusProto;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import io.grpc.stub.ServerCallStreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static ai.pipestream.integration.ledger.LedgerFixtures.access;
import static ai.pipestream.integration.ledger.LedgerFixtures.asset;
import static ai.pipestream.integration.ledger.LedgerFixtures.derived;
import static ai.pipestream.integration.ledger.LedgerFixtures.ref;
import static ai.pipestream.integration.ledger.LedgerFixtures.time;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** Both ledger services over in-process gRPC. */
class LedgerGrpcServiceTest {

    private static final EntityRef SPACE = ref("space", "S1");
    private static final EntityRef PAGE = ref("page", "1");

    private Ledger ledger;
    private Server server;
    private ManagedChannel channel;
    private LedgerServiceGrpc.LedgerServiceBlockingStub reads;
    private LedgerServiceGrpc.LedgerServiceStub asyncReads;
    private LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub writes;
    private LedgerWriteServiceGrpc.LedgerWriteServiceStub asyncWrites;

    /** Opens the ledger the tests run against. */
    Ledger open(InstantSource clock) throws Exception {
        return new Ledger(clock);
    }

    @BeforeEach
    void start() throws Exception {
        ledger = open(new LedgerFixtures.TestClock());
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(new LedgerGrpcService(ledger))
                .addService(new LedgerWriteGrpcService(ledger))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        reads = LedgerServiceGrpc.newBlockingStub(channel);
        asyncReads = LedgerServiceGrpc.newStub(channel);
        writes = LedgerWriteServiceGrpc.newBlockingStub(channel);
        asyncWrites = LedgerWriteServiceGrpc.newStub(channel);
    }

    @AfterEach
    void stop() {
        if (channel != null) {
            channel.shutdownNow();
        }
        if (server != null) {
            server.shutdownNow();
        }
        if (ledger != null) {
            ledger.close();
        }
    }

    /** A client that takes a server stream one message at a time, when the test asks. */
    private static final class Pull<Q, R> implements ClientResponseObserver<Q, R> {

        private final List<R> received = new CopyOnWriteArrayList<>();
        private ClientCallStreamObserver<Q> call;
        private volatile Throwable error;
        private volatile boolean completed;

        @Override
        public void beforeStart(ClientCallStreamObserver<Q> requestStream) {
            call = requestStream;
            requestStream.disableAutoRequestWithInitial(0);
        }

        @Override
        public void onNext(R value) {
            received.add(value);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }

        void take(int count) {
            call.request(count);
        }

        /** Waits until so many messages came; the ones after them are not waited for. */
        List<R> await(int count) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (received.size() < count && error == null && System.nanoTime() < deadline) {
                Thread.sleep(2);
            }
            return List.copyOf(received);
        }
    }

    /** The server side of a stream whose client is ready when the test says so. */
    private static final class Taken<T> extends ServerCallStreamObserver<T> {

        private final List<T> sent = new CopyOnWriteArrayList<>();
        private volatile boolean ready;
        private Runnable onReady = () -> { };
        private Throwable error;
        private boolean completed;

        Taken(boolean ready) {
            this.ready = ready;
        }

        void becomeReady() {
            ready = true;
            onReady.run();
        }

        @Override
        public boolean isReady() {
            return ready;
        }

        @Override
        public void setOnReadyHandler(Runnable handler) {
            onReady = handler;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public void setOnCancelHandler(Runnable handler) {
        }

        @Override
        public void setCompression(String compression) {
        }

        @Override
        public void setMessageCompression(boolean enable) {
        }

        @Override
        public void disableAutoInboundFlowControl() {
        }

        @Override
        public void request(int count) {
        }

        @Override
        public void onNext(T value) {
            sent.add(value);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
        }

        @Override
        public void onCompleted() {
            completed = true;
        }
    }

    private RecordAssetResponse record(Asset.Builder asset) {
        return writes.recordAsset(RecordAssetRequest.newBuilder().setAsset(asset).build());
    }

    private static Status.Code code(Runnable call) {
        return catchThrowableOfType(StatusRuntimeException.class, call::run).getStatus().getCode();
    }

    private static <T> List<T> drain(java.util.Iterator<T> stream) {
        List<T> all = new ArrayList<>();
        stream.forEachRemaining(all::add);
        return all;
    }

    // ---- positions -------------------------------------------------------------

    @Test
    void beginPassAndTakePositionAnswerGrowingPositions() {
        long begin = writes.beginPass(BeginPassRequest.newBuilder()
                .setConnectionId("c1").setRunId("run-1").build()).getPosition();
        long written = record(asset(PAGE, "1")).getAsset().getRowVersion();
        long taken = writes.takePosition(TakePositionRequest.getDefaultInstance()).getPosition();

        assertThat(List.of(begin, written, taken)).isSorted().doesNotHaveDuplicates();
        assertThat(begin).isPositive();
    }

    // ---- RecordAsset, GetAsset -------------------------------------------------

    @Test
    void aRecordedAssetIsAnsweredAndReadBack() {
        RecordAssetResponse written = record(asset(PAGE, "1").setObservedAt(time(100)));
        RecordAssetResponse replay = record(asset(PAGE, "1").setObservedAt(time(100)));
        RecordAssetResponse late = record(asset(PAGE, "0").setObservedAt(time(50)));
        RecordAssetResponse access = record(asset(PAGE, "1").setAccess(access(ref("space-acl", "S1"))));

        assertThat(written.getWritten()).isTrue();
        assertThat(written.getAsset().getAssetId()).isEqualTo("confluence:c1:page:1");
        assertThat(replay.getWritten()).isFalse();
        assertThat(replay.getLate()).isFalse();
        assertThat(late.getLate()).isTrue();
        assertThat(late.getWritten()).isFalse();
        assertThat(access.getAccessWritten()).isTrue();
        assertThat(access.getWritten()).isFalse();
        assertThat(reads.getAsset(GetAssetRequest.newBuilder().setRef(PAGE).build()).getAsset())
                .isEqualTo(access.getAsset());
    }

    @Test
    void aSourceGuardThatNoLongerHoldsIsAnsweredAsStale() {
        EntityRef text = ref("text", "1#0");
        record(asset(PAGE, "2"));

        RecordAssetResponse stale = writes.recordAsset(RecordAssetRequest.newBuilder()
                .setAsset(derived(text, "t1", PAGE, "1"))
                .setSourceGuard(SourceGuard.newBuilder().setSource(PAGE).setRevisionId("1"))
                .build());
        RecordAssetResponse current = writes.recordAsset(RecordAssetRequest.newBuilder()
                .setAsset(derived(text, "t2", PAGE, "2"))
                .setSourceGuard(SourceGuard.newBuilder().setSource(PAGE).setRevisionId("2"))
                .build());

        assertThat(stale.getStaleSource()).isTrue();
        assertThat(stale.getWritten()).isFalse();
        assertThat(current.getStaleSource()).isFalse();
        assertThat(current.getWritten()).isTrue();
    }

    @Test
    void anUnknownAssetIsNotFoundAndABrokenRequestIsInvalid() {
        assertThat(code(() -> reads.getAsset(GetAssetRequest.newBuilder().setRef(PAGE).build())))
                .isEqualTo(Status.Code.NOT_FOUND);
        assertThat(code(() -> reads.getAsset(GetAssetRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> writes.recordAsset(RecordAssetRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> record(asset(PAGE, ""))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aRevisionConflictTravelsAsFailedPreconditionWithItsReason() throws Exception {
        record(asset(PAGE, "1"));

        StatusRuntimeException conflict = catchThrowableOfType(StatusRuntimeException.class,
                () -> record(asset(PAGE, "1").setFingerprint("other")));

        assertThat(conflict.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        ErrorInfo info = StatusProto.fromThrowable(conflict).getDetails(0).unpack(ErrorInfo.class);
        assertThat(info.getReason()).isEqualTo("REVISION_CONFLICT");
        assertThat(info.getDomain()).isEqualTo("integration.pipestream.ai");
        assertThat(info.getMetadataMap()).containsEntry("asset_id", "confluence:c1:page:1");
    }

    // ---- MarkAssetSeen, RefreshAccess ------------------------------------------

    @Test
    void markAssetSeenAnswersWhetherALiveRowWasMarked() {
        long written = record(asset(PAGE, "1")).getAsset().getSeenPosition();

        boolean found = writes.markAssetSeen(MarkAssetSeenRequest.newBuilder()
                .setRef(PAGE).setRunId("run-2").build()).getFound();
        boolean unknown = writes.markAssetSeen(MarkAssetSeenRequest.newBuilder()
                .setRef(ref("page", "unknown")).setRunId("run-2").build()).getFound();

        Asset row = reads.getAsset(GetAssetRequest.newBuilder().setRef(PAGE).build()).getAsset();
        assertThat(found).isTrue();
        assertThat(unknown).isFalse();
        assertThat(row.getSeenPosition()).isGreaterThan(written);
        assertThat(row.getRunId()).isEqualTo("run-2");
    }

    @Test
    void refreshAccessAnswersTheRowsItRefreshedAPageAtATime() {
        EntityRef acl = ref("space-acl", "S1");
        record(asset(acl, "1"));
        record(asset(PAGE, "1").setAccess(access(acl)));
        record(asset(ref("page", "2"), "1").setAccess(access(acl)));
        record(asset(acl, "2"));

        RefreshAccessResponse first = writes.refreshAccess(RefreshAccessRequest.newBuilder()
                .setControl(acl).setPageSize(1).build());
        RefreshAccessResponse second = writes.refreshAccess(RefreshAccessRequest.newBuilder()
                .setConnectionId("c1").build());

        assertThat(first.getAssetsList()).extracting(Asset::getRef).containsExactly(PAGE);
        assertThat(first.getNextPageToken()).isNotEmpty();
        assertThat(second.getAssetsList()).extracting(Asset::getRef)
                .containsExactly(ref("page", "2"));
        assertThat(second.getNextPageToken()).isEmpty();
        assertThat(code(() -> writes.refreshAccess(RefreshAccessRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // ---- DeleteAsset, Reconcile, ReconcileScope --------------------------------

    @Test
    void deleteAssetStreamsTheNamedRowFirstThenItsCascades() {
        record(asset(SPACE, "1"));
        record(asset(PAGE, "1").setScope(SPACE));
        record(derived(ref("text", "1#0"), "t1", PAGE, "1"));

        List<DeleteAssetResponse> marked = drain(writes.deleteAsset(DeleteAssetRequest.newBuilder()
                .setRef(SPACE).setRunId("run-2").setCursor("c").setObservedAt(time(500)).build()));

        assertThat(marked).extracting(response -> response.getAsset().getRef())
                .containsExactly(SPACE, PAGE, ref("text", "1#0"));
        assertThat(marked).extracting(DeleteAssetResponse::getCascaded)
                .containsExactly(false, true, true);
        assertThat(marked).extracting(response -> response.getAsset().getStatus())
                .containsOnly(AssetStatus.ASSET_STATUS_DELETED);
        assertThat(marked.get(0).getAsset().getCursor()).isEqualTo("c");
        assertThat(marked.get(2).getAsset().getObservedAt()).isEqualTo(time(500));
    }

    @Test
    void aDeleteStreamIsSentAsTheClientTakesIt() {
        record(asset(SPACE, "1"));
        record(asset(PAGE, "1").setScope(SPACE));
        record(asset(ref("page", "2"), "1").setScope(SPACE));
        Pull<DeleteAssetRequest, DeleteAssetResponse> pull = new Pull<>();

        asyncWrites.deleteAsset(DeleteAssetRequest.newBuilder().setRef(SPACE).build(), pull);
        int beforeAnyRequest = pull.received.size();
        pull.take(1);
        int afterOne = pull.received.size();
        boolean completedEarly = pull.completed;
        pull.take(5);

        assertThat(beforeAnyRequest).isZero();
        assertThat(afterOne).isEqualTo(1);
        assertThat(completedEarly).isFalse();
        assertThat(pull.received).hasSize(3);
        assertThat(pull.completed).isTrue();
        assertThat(pull.error).isNull();
    }

    @Test
    void aDeleteOrAReconcileThatFailsPartWayStreamsWhatItMarkedBeforeTheError() {
        HoldingStore store = new HoldingStore(new MemoryLedgerStore());
        try (Ledger batched = new Ledger(store, new LedgerFixtures.TestClock(), 1)) {
            LedgerWriteGrpcService service = new LedgerWriteGrpcService(batched);
            batched.record(asset(SPACE, "1").build(), Optional.empty());
            for (int i = 0; i < 4; i++) {
                batched.record(asset(ref("page", "p" + i), "1").setScope(SPACE).build(), Optional.empty());
            }
            long begin = batched.takePosition();

            store.failAfter(2);
            Taken<ReconcileScopeResponse> reconciled = new Taken<>(true);
            service.reconcileScope(ReconcileScopeRequest.newBuilder().setConnectionId("c1").setScope(SPACE)
                    .addKinds("page").setBeginPosition(begin).build(), reconciled);
            store.failAfter(2);
            Taken<DeleteAssetResponse> deleted = new Taken<>(false);
            service.deleteAsset(DeleteAssetRequest.newBuilder().setRef(SPACE).build(), deleted);
            store.repair();

            assertThat(reconciled.sent).extracting(row -> row.getAsset().getRef())
                    .containsExactly(ref("page", "p0"), ref("page", "p1"));
            assertThat(Status.fromThrowable(reconciled.error).getCode()).isEqualTo(Status.Code.INTERNAL);
            assertThat(deleted.sent).isEmpty();
            assertThat(deleted.error).isNull();
            deleted.becomeReady();
            assertThat(deleted.sent).extracting(row -> row.getAsset().getRef())
                    .containsExactly(SPACE, ref("page", "p2"));
            assertThat(Status.fromThrowable(deleted.error).getCode()).isEqualTo(Status.Code.INTERNAL);
            assertThat(deleted.completed).isFalse();
        }
    }

    @Test
    void aDeleteThatMarksNothingCompletesAnEmptyStream() {
        assertThat(drain(writes.deleteAsset(DeleteAssetRequest.newBuilder().setRef(PAGE).build())))
                .isEmpty();
    }

    @Test
    void reconcileStreamsTheRowsItMarked() {
        record(asset(SPACE, "1"));
        record(asset(PAGE, "1").setScope(SPACE));
        record(asset(ref("space", "S2"), "1"));
        long begin = writes.beginPass(BeginPassRequest.getDefaultInstance()).getPosition();
        record(asset(ref("space", "S2"), "1"));

        List<ReconcileResponse> marked = drain(writes.reconcile(ReconcileRequest.newBuilder()
                .setConnectionId("c1").setRunId("run-2").addKinds("space")
                .setBeginPosition(begin).setObservedAt(time(900)).build()));

        assertThat(marked).extracting(response -> response.getAsset().getRef())
                .containsExactly(SPACE, PAGE);
        assertThat(marked).extracting(ReconcileResponse::getCascaded).containsExactly(false, true);
        assertThat(marked.get(0).getAsset().getObservedAt()).isEqualTo(time(900));
        assertThat(code(() -> drain(writes.reconcile(ReconcileRequest.newBuilder()
                .setConnectionId("c1").setBeginPosition(begin).build()))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void reconcileScopeStreamsTheRowsItMarkedAndNeedsAScope() {
        record(asset(SPACE, "1"));
        record(asset(PAGE, "1").setScope(SPACE));
        record(asset(ref("page", "2"), "1").setScope(SPACE));
        long begin = writes.beginPass(BeginPassRequest.getDefaultInstance()).getPosition();
        record(asset(PAGE, "1").setScope(SPACE));

        List<ReconcileScopeResponse> marked = drain(writes.reconcileScope(
                ReconcileScopeRequest.newBuilder().setConnectionId("c1").setRunId("run-2")
                        .addKinds("page").setScope(SPACE).setBeginPosition(begin).build()));

        assertThat(marked).extracting(response -> response.getAsset().getRef())
                .containsExactly(ref("page", "2"));
        assertThat(marked.get(0).getCascaded()).isFalse();
        assertThat(code(() -> drain(writes.reconcileScope(ReconcileScopeRequest.newBuilder()
                .setConnectionId("c1").addKinds("page").setBeginPosition(begin).build()))))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // ---- checkpoint ------------------------------------------------------------

    @Test
    void aCheckpointIsMergedReadBackAndSaysWhichScopesItLeftOut() {
        record(asset(SPACE, "1"));
        long begin = writes.beginPass(BeginPassRequest.getDefaultInstance()).getPosition();
        drain(writes.deleteAsset(DeleteAssetRequest.newBuilder().setRef(SPACE).build()));
        ScopeCursor all = ScopeCursor.newBuilder().setCursor("all").build();

        PutCheckpointResponse put = writes.putCheckpoint(PutCheckpointRequest.newBuilder()
                .setCheckpoint(Checkpoint.newBuilder().setConnectionId("c1").setRunId("run-1")
                        .addCursors(all)
                        .addCursors(ScopeCursor.newBuilder().setScope(SPACE).setCursor("s")))
                .setBeginPosition(begin)
                .build());

        assertThat(put.getSkippedScopesList()).containsExactly(SPACE);
        assertThat(put.getCheckpoint().getCursorsList()).containsExactly(all);
        assertThat(reads.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId("c1").build())
                .getCheckpoint()).isEqualTo(put.getCheckpoint());
        assertThat(reads.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId("c9").build())
                .getCheckpoint())
                .isEqualTo(Checkpoint.newBuilder().setConnectionId("c9").build());
        assertThat(code(() -> reads.getCheckpoint(GetCheckpointRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> writes.putCheckpoint(PutCheckpointRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void theProgressOfASweepIsServedWithTheCheckpoint() {
        record(asset(SPACE, "1"));
        long begin = writes.beginPass(BeginPassRequest.newBuilder().setConnectionId("c1").setRunId("run-1")
                .build()).getPosition();
        PutSweepProgressRequest progress = PutSweepProgressRequest.newBuilder().setConnectionId("c1")
                .setRunId("run-1").setScope(SPACE).setCursor("page-7").setBeginPosition(begin).build();
        ScopeCursor stored = ScopeCursor.newBuilder().setScope(SPACE).setSweepCursor("page-7")
                .setSweepBeginPosition(begin).build();

        assertThat(writes.putSweepProgress(progress))
                .isEqualTo(PutSweepProgressResponse.newBuilder().setEntry(stored).build());
        assertThat(reads.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId("c1").build())
                .getCheckpoint().getCursorsList()).containsExactly(stored);

        drain(writes.deleteAsset(DeleteAssetRequest.newBuilder().setRef(SPACE).build()));
        assertThat(writes.putSweepProgress(progress))
                .isEqualTo(PutSweepProgressResponse.newBuilder().setSkipped(true).build());
        assertThat(code(() -> writes.putSweepProgress(PutSweepProgressRequest.getDefaultInstance())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    private static ScopeCursor entry(EntityRef scope) {
        return ScopeCursor.newBuilder().setScope(scope).setCursor("at-" + scope.getNativeId()).build();
    }

    /** Reads the entries of scopes page by page, and checks the size of every page but the last. */
    private List<ScopeCursor> entries(int pageSize, EntityRef... scopes) {
        List<ScopeCursor> entries = new ArrayList<>();
        GetCheckpointRequest.Builder request = GetCheckpointRequest.newBuilder().setConnectionId("c1")
                .addAllScopes(List.of(scopes)).setPageSize(pageSize);
        do {
            GetCheckpointResponse page = reads.getCheckpoint(request.build());
            assertThat(page.getCheckpoint().getRunId()).isEqualTo("run-1");
            if (!page.getNextPageToken().isEmpty()) {
                assertThat(page.getCheckpoint().getCursorsCount()).isEqualTo(pageSize);
            }
            entries.addAll(page.getCheckpoint().getCursorsList());
            request.setPageToken(page.getNextPageToken());
        } while (!request.getPageToken().isEmpty());
        return entries;
    }

    @Test
    void aCheckpointIsReadInPagesAndForTheScopesNamedWithWhatIsRecordedUnderThem() {
        EntityRef other = ref("space", "S2");
        EntityRef child = ref("page", "P2");
        EntityRef elsewhere = ref("page", "P3");
        EntityRef unknown = ref("page", "P4");
        record(asset(SPACE, "1"));
        record(asset(other, "1"));
        record(asset(PAGE, "1").setScope(SPACE));
        record(asset(child, "1").setScope(PAGE));
        record(asset(elsewhere, "1").setScope(other));
        ScopeCursor all = ScopeCursor.newBuilder().setCursor("all").build();
        writes.putCheckpoint(PutCheckpointRequest.newBuilder().setBeginPosition(1)
                .setCheckpoint(Checkpoint.newBuilder().setConnectionId("c1").setRunId("run-1")
                        .addCursors(entry(other)).addCursors(entry(elsewhere)).addCursors(entry(SPACE))
                        .addCursors(entry(unknown)).addCursors(all).addCursors(entry(child))).build());

        for (int pageSize : List.of(1, 2, 5, 6, 100)) {
            assertThat(entries(pageSize)).as("pages of %d", pageSize).containsExactly(all, entry(child),
                    entry(elsewhere), entry(unknown), entry(SPACE), entry(other));
            assertThat(entries(pageSize, SPACE)).as("pages of %d", pageSize).containsExactly(all, entry(child),
                    entry(unknown), entry(SPACE));
            assertThat(entries(pageSize, elsewhere, ref("space", "S9"))).as("pages of %d", pageSize)
                    .containsExactly(all, entry(elsewhere), entry(unknown));
        }
        assertThat(code(() -> reads.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId("c1")
                .setPageToken("nonsense").build()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> reads.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId("c1")
                .addScopes(EntityRef.getDefaultInstance()).build()))).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // ---- RecordDelivery, RecordHookRun, lists ----------------------------------

    @Test
    void aDeliveryOutcomeIsRecordedAndDecidesWhatTheBindingHasStillToReceive() {
        long version = record(asset(PAGE, "1")).getAsset().getRowVersion();
        ListUndeliveredRequest due = ListUndeliveredRequest.newBuilder()
                .setConnectionId(PAGE.getConnectionId()).setBindingId("b1").build();
        ListUndeliveredResponse before = reads.listUndelivered(due);

        Asset failed = writes.recordDelivery(RecordDeliveryRequest.newBuilder()
                .setRef(PAGE).setBindingId("b1").setRowVersion(version)
                .setErrorMessage("refused").build()).getAsset();
        Asset acked = writes.recordDelivery(RecordDeliveryRequest.newBuilder()
                .setRef(PAGE).setBindingId("b1").setRowVersion(version)
                .setAck(DeliveryAck.getDefaultInstance()).build()).getAsset();

        assertThat(before.getAssetsList()).extracting(Asset::getRef).containsExactly(PAGE);
        assertThat(failed.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_FAILED);
        assertThat(failed.getErrorMessage()).isEqualTo("refused");
        assertThat(acked.getStatus()).isEqualTo(AssetStatus.ASSET_STATUS_SYNCED);
        assertThat(acked.getDeliveries(0).getDeliveredRowVersion()).isEqualTo(version);
        assertThat(reads.listUndelivered(due).getAssetsList()).isEmpty();
        assertThat(code(() -> reads.listUndelivered(due.toBuilder().clearConnectionId().build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> reads.listUndelivered(due.toBuilder().clearBindingId().build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> reads.listUndelivered(due.toBuilder().setPageToken("x").build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> writes.recordDelivery(RecordDeliveryRequest.newBuilder()
                .setRef(PAGE).setBindingId("b1").setRowVersion(version).build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(code(() -> writes.recordDelivery(RecordDeliveryRequest.newBuilder()
                .setRef(ref("page", "unknown")).setBindingId("b1").setRowVersion(version)
                .setAck(DeliveryAck.getDefaultInstance()).build())))
                .isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void aHookRunIsRecordedOnlyWhileTheRowIsWhereTheRunStarted() {
        record(asset(PAGE, "1"));
        HookRun run = HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                .setHookId("parse").setHookVersion("1").setRevisionId("1")
                .build();

        RecordHookRunResponse recorded = writes.recordHookRun(RecordHookRunRequest.newBuilder()
                .setRef(PAGE).setHookRun(run).build());
        record(asset(PAGE, "2"));
        RecordHookRunResponse moved = writes.recordHookRun(RecordHookRunRequest.newBuilder()
                .setRef(PAGE).setHookRun(run.toBuilder().setHookId("ocr")).build());

        assertThat(recorded.getRecorded()).isTrue();
        assertThat(recorded.getAsset().getHookRunsList()).extracting(HookRun::getHookId)
                .containsExactly("parse");
        assertThat(moved.getRecorded()).isFalse();
        assertThat(moved.getAsset().getHookRunsList()).extracting(HookRun::getHookId)
                .containsExactly("parse");
    }

    @Test
    void aWriteReceiptIsStoredAndItsEchoIsMarkedSelfWrite() {
        record(asset(PAGE, "1"));
        WriteReceipt receipt = WriteReceipt.newBuilder().setEntity(PAGE).setRevisionId("2").build();

        RecordWriteReceiptResponse stored = writes.recordWriteReceipt(RecordWriteReceiptRequest.newBuilder()
                .setReceipt(receipt).setBindingId("writeback-1").build());

        assertThat(stored.getAsset().getLastWrite()).isEqualTo(receipt);
        assertThat(stored.getAsset().getLastWriteBindingId()).isEqualTo("writeback-1");
        assertThat(record(asset(PAGE, "2")).getAsset().getSelfWrite()).isTrue();
        assertThat(code(() -> writes.recordWriteReceipt(RecordWriteReceiptRequest.newBuilder()
                .setReceipt(receipt.toBuilder().clearRevisionId()).build())))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void assetsAndRevisionsAreListedAPageAtATime() {
        record(asset(PAGE, "1"));
        record(asset(PAGE, "2"));
        record(asset(ref("page", "2"), "1"));
        record(asset(SPACE, "1"));

        ListAssetsResponse first = reads.listAssets(ListAssetsRequest.newBuilder()
                .addKinds("page").setPageSize(1).build());
        ListAssetsResponse second = reads.listAssets(ListAssetsRequest.newBuilder()
                .addKinds("page").setPageSize(1).setPageToken(first.getNextPageToken()).build());

        assertThat(first.getAssetsList()).extracting(Asset::getRef).containsExactly(PAGE);
        assertThat(second.getAssetsList()).extracting(Asset::getRef)
                .containsExactly(ref("page", "2"));
        assertThat(second.getNextPageToken()).isEmpty();
        assertThat(reads.listAssetRevisions(ListAssetRevisionsRequest.newBuilder().setRef(PAGE)
                .build()).getRevisionsList()).extracting(Asset::getRevisionId)
                .containsExactly("2", "1");
    }

    // ---- Watch -----------------------------------------------------------------

    /** The entity and revision of each row a watch sent. */
    private static List<String> sent(List<WatchResponse> responses) {
        return responses.stream().map(WatchResponse::getAsset)
                .map(row -> row.getRef().getNativeId() + "@" + row.getRevisionId()).toList();
    }

    @Test
    void watchSendsTheRowsOfTheConnectionAsTheyAreAndThenEachAsItIsWritten() throws Exception {
        Asset before = record(asset(PAGE, "1")).getAsset();
        record(asset(ref("c2", "page", "1"), "1"));
        Pull<WatchRequest, WatchResponse> pull = new Pull<>();

        asyncReads.watch(WatchRequest.newBuilder().setConnectionId("c1").build(), pull);
        pull.take(10);
        assertThat(pull.await(1)).extracting(WatchResponse::getAsset).containsExactly(before);
        Asset written = record(asset(PAGE, "2")).getAsset();
        assertThat(pull.await(2)).extracting(WatchResponse::getAsset).containsExactly(before, written);
        record(asset(ref("c2", "page", "1"), "2"));
        Asset deleted = drain(writes.deleteAsset(DeleteAssetRequest.newBuilder().setRef(PAGE).build()))
                .get(0).getAsset();

        assertThat(pull.await(3)).extracting(WatchResponse::getAsset).containsExactly(before, written, deleted);
        assertThat(pull.completed).isFalse();
        assertThat(pull.error).isNull();
    }

    @Test
    void aWatchGoesOnAfterThePositionItIsGivenInRowVersionOrder() throws Exception {
        record(asset(ref("page", "a"), "1"));
        long position = record(asset(ref("page", "b"), "1")).getAsset().getRowVersion();
        record(asset(ref("page", "c"), "1"));
        record(asset(ref("page", "a"), "2"));
        Pull<WatchRequest, WatchResponse> pull = new Pull<>();

        asyncReads.watch(WatchRequest.newBuilder().setConnectorId("confluence").setAfterPosition(position).build(),
                pull);
        pull.take(10);

        assertThat(sent(pull.await(2))).containsExactly("c@1", "a@2");
    }

    @Test
    void aSightingAnOutcomeAndAReceiptAreNotSent() throws Exception {
        Asset written = record(asset(PAGE, "1")).getAsset();
        Pull<WatchRequest, WatchResponse> pull = new Pull<>();
        asyncReads.watch(WatchRequest.getDefaultInstance(), pull);
        pull.take(10);
        pull.await(1);

        record(asset(PAGE, "1"));
        writes.markAssetSeen(MarkAssetSeenRequest.newBuilder().setRef(PAGE).setRunId("run-2").build());
        writes.recordDelivery(RecordDeliveryRequest.newBuilder().setRef(PAGE).setBindingId("b1")
                .setRowVersion(written.getRowVersion()).setAck(DeliveryAck.getDefaultInstance()).build());
        writes.recordHookRun(RecordHookRunRequest.newBuilder().setRef(PAGE)
                .setHookRun(HookRun.newBuilder().setResult(HookResult.HOOK_RESULT_COMPLETED)
                        .setHookId("parse").setRevisionId("1")).build());
        writes.recordWriteReceipt(RecordWriteReceiptRequest.newBuilder().setReceipt(
                WriteReceipt.newBuilder().setEntity(PAGE).setRevisionId("2")).build());
        record(asset(ref("page", "2"), "1"));

        assertThat(sent(pull.await(2))).containsExactly("1@1", "2@1");
    }

    @Test
    void aLiveWatchSendsOnlyTheRowsWrittenAfterTheCall() throws Exception {
        record(asset(PAGE, "1"));
        Pull<WatchRequest, WatchResponse> pull = new Pull<>();

        asyncReads.watch(WatchRequest.newBuilder().setAfterPosition(1).setLiveOnly(true).build(), pull);
        pull.take(10);
        Asset written = record(asset(PAGE, "2")).getAsset();

        assertThat(pull.await(1)).extracting(WatchResponse::getAsset).containsExactly(written);
    }

    @Test
    void aSlowWatcherIsSentEachRowOnceAsItIsWhenTheStreamReachesIt() throws Exception {
        try (Ledger small = new Ledger(1)) {
            Taken<WatchResponse> watcher = new Taken<>(false);
            for (String id : List.of("a", "b", "c")) {
                small.record(asset(ref("page", id), "1").build(), Optional.empty());
            }
            new LedgerGrpcService(small).watch(WatchRequest.getDefaultInstance(), watcher);
            Thread.sleep(50);

            assertThat(watcher.sent).isEmpty();
            small.record(asset(ref("page", "b"), "2").build(), Optional.empty());
            small.record(asset(ref("page", "b"), "3").build(), Optional.empty());
            watcher.becomeReady();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (watcher.sent.size() < 3 && System.nanoTime() < deadline) {
                Thread.sleep(2);
            }

            assertThat(sent(List.copyOf(watcher.sent))).containsExactly("a@1", "c@1", "b@3");
            assertThat(watcher.error).isNull();
        }
    }

    @Test
    void aWatchFromANegativePositionIsRefused() {
        assertThat(code(() -> reads.watch(WatchRequest.newBuilder().setAfterPosition(-1).build()).hasNext()))
                .isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aCancelledWatchStopsReceiving() throws Exception {
        Pull<WatchRequest, WatchResponse> pull = new Pull<>();
        asyncReads.watch(WatchRequest.getDefaultInstance(), pull);
        pull.take(10);
        record(asset(PAGE, "1"));
        pull.await(1);

        pull.call.cancel("done", null);
        record(asset(PAGE, "2"));
        Thread.sleep(50);

        assertThat(pull.received).hasSize(1);
        assertThat(Status.fromThrowable(pull.error).getCode()).isEqualTo(Status.Code.CANCELLED);
    }
}
