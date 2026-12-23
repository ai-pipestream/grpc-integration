package ai.pipestream.integration.entity;

import static ai.pipestream.integration.entity.WritingConnector.READ_AT;
import static ai.pipestream.integration.entity.WritingConnector.page;
import static ai.pipestream.integration.entity.WritingConnector.ref;
import static ai.pipestream.integration.entity.WritingConnector.upsert;
import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.CancelRunRequest;
import ai.pipestream.integration.v1.Entity;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetAssetRequest;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetRunRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchOpen;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.server.WatchSource;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.Timestamp;
import com.google.rpc.Code;
import com.google.rpc.RetryInfo;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A watch run with a full pass interval over a real catalog and ledger and a
 * connector that serves WatchChanges with {@code WatchStream}: which scopes
 * each pass sweeps in full, which markers the core reconciles and what the
 * checkpoint holds, over streams that break.
 */
class FullSweepWatchTest {

    private static final Instant T0 = Instant.parse("2026-06-01T00:00:00Z");

    /** One pass of the source: the frames it sends, then how it ends. */
    private record Pass(List<ExtractEvent> frames, java.time.Duration takes, boolean breaks, ScopeCursor... cursors) {
    }

    /** Plays one {@link Pass} per pass of the streams, under a clock the test moves. */
    private static final class Source implements WatchSource, InstantSource {
        final AtomicReference<Instant> now = new AtomicReference<>(T0);
        final Queue<Pass> passes = new ConcurrentLinkedQueue<>();
        /** The cursors each pass was given. */
        final List<List<ScopeCursor>> since = new CopyOnWriteArrayList<>();

        @Override
        public Instant instant() {
            return now.get();
        }

        @Override
        public PassCompleted pass(List<ScopeCursor> from, Trigger trigger, Consumer<ExtractEvent> send,
                BooleanSupplier ended) {
            Pass pass = passes.remove();
            since.add(from);
            pass.frames().forEach(send);
            now.updateAndGet(instant -> instant.plus(pass.takes()));
            if (pass.breaks()) {
                throw down();
            }
            return PassCompleted.newBuilder().addAllCursors(Arrays.asList(pass.cursors())).build();
        }
    }

    private final WritingConnector connector = new WritingConnector();
    private final Source source = new Source();
    private CoreFixture core;

    @BeforeEach
    void start() throws Exception {
        core = new CoreFixture(connector, Timestamp.getDefaultInstance(), java.time.Duration.ofSeconds(5));
        connector.watchSource = source;
        connector.watchClock = source;
    }

    @AfterEach
    void stop() {
        core.close();
    }

    private static StatusRuntimeException down() {
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder()
                .setCode(Code.UNAVAILABLE_VALUE).setMessage("down").addDetails(Any.pack(RetryInfo.newBuilder()
                        .setRetryDelay(Duration.newBuilder().setNanos(20_000_000)).build())).build());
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

    /** The marker of a space's sweep that listed its pages in full, with its cursor (none when empty). */
    private static ExtractEvent marker(String space, String cursor) {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setScope(ref("space", space))
                .setCursor(cursor).setStartedAt(READ_AT).addEnumeratedKinds("page")).build();
    }

    /** The marker of the connection-level sweep, which has no cursor and lists nothing in full. */
    private static ExtractEvent connectionMarker() {
        return ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder().setStartedAt(READ_AT)).build();
    }

    private static Pass pass(ExtractEvent... frames) {
        return new Pass(List.of(frames), java.time.Duration.ZERO, false);
    }

    private static Pass breaking(java.time.Duration takes, ExtractEvent... frames) {
        return new Pass(List.of(frames), takes, true);
    }

    /** The entry of a space, connection-wide for null: its cursor and the time its full sweep counts from. */
    private static ScopeCursor entry(String space, String cursor, Instant sweptAt) {
        ScopeCursor.Builder entry = ScopeCursor.newBuilder().setCursor(cursor);
        if (space != null) {
            entry.setScope(ref("space", space));
        }
        if (sweptAt != null) {
            entry.setFullSweepAt(Timestamp.newBuilder().setSeconds(sweptAt.getEpochSecond()));
        }
        return entry.build();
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

    /** The {@code number}th WatchChanges open as the core sent it, waiting for up to ten seconds until it came. */
    private WatchOpen opened(int number) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            List<WatchOpen> opens = connector.calls.stream().filter(WatchOpen.class::isInstance)
                    .map(WatchOpen.class::cast).toList();
            if (opens.size() >= number) {
                return opens.get(number - 1);
            }
            Thread.sleep(20);
        }
        throw new AssertionError("fewer than " + number + " WatchChanges opens: " + connector.calls);
    }

    private List<ScopeCursor> checkpoint() {
        return core.ledger.getCheckpoint(GetCheckpointRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .build()).getCheckpoint().getCursorsList();
    }

    private boolean deleted(String nativeId) {
        return core.ledger.getAsset(GetAssetRequest.newBuilder().setRef(ref("page", nativeId)).build()).getAsset()
                .hasDeletedAt();
    }

    /** The reconciles made since the last call. */
    private List<String> reconciles() {
        List<String> reconciles = core.ledgerWrites.stream().filter(name -> name.startsWith("Reconcile")).toList();
        core.ledgerWrites.clear();
        return reconciles;
    }

    /** Spaces S1 (pages P1 and P2), S2 (pages P5 and P6) and S3 (pages P8 and P9) as an earlier pass recorded them. */
    private void seed() {
        connector.extractFrames = List.of(space("S1"), space("S2"), space("S3"), pageIn("S1", "P1"),
                pageIn("S1", "P2"), pageIn("S2", "P5"), pageIn("S2", "P6"), pageIn("S3", "P8"), pageIn("S3", "P9"),
                ExtractEvent.newBuilder().setPassCompleted(PassCompleted.getDefaultInstance()).build());
        String runId = core.stub.startExtract(StartExtractRequest.newBuilder()
                .setConnectionId(CoreFixture.CONNECTION).build()).getRun().getRunId();
        core.stub.withDeadlineAfter(10, TimeUnit.SECONDS).watchRun(WatchRunRequest.newBuilder().setRunId(runId)
                .build()).forEachRemaining(frame -> { });
        core.ledgerWrites.clear();
    }

    @Test
    void aFullSweepOverStreamsThatBreakHoldsOneTimeAndIsReconciledOncePerScopeAndInterval() throws Exception {
        seed();
        java.time.Duration twentyMinutes = java.time.Duration.ofMinutes(20);
        // The first stream sweeps S1 in full and breaks ten minutes later, in the sweep of S2.
        source.passes.add(breaking(java.time.Duration.ofMinutes(10), pageIn("S1", "P1"), marker("S1", "a1"),
                pageIn("S2", "P5")));
        // The second goes on: S1 from its cursor, S2 in full, S3, which has no cursor, and the connection.
        source.passes.add(pass(pageIn("S1", "P1"), marker("S1", "a2"), pageIn("S2", "P5"), marker("S2", "b1"),
                pageIn("S3", "P8"), marker("S3", ""), connectionMarker()));

        String run = core.stub.startWatch(StartWatchRequest.newBuilder().setConnectionId(CoreFixture.CONNECTION)
                .setPollInterval(Duration.newBuilder().setSeconds(twentyMinutes.toSeconds()))
                .setFullPassInterval(Duration.newBuilder().setSeconds(3600)).build()).getRun().getRunId();
        until(run, read -> read.getPasses() == 1);

        assertThat(opened(1).getSinceList()).isEmpty();
        assertThat(opened(2).getSinceList()).containsExactly(entry("S1", "a1", T0));
        assertThat(source.since).containsExactly(List.of(), List.of(entry("S1", "a1", T0)));
        assertThat(checkpoint()).as("every scope holds the time the first stream began the sweep")
                .containsExactly(entry(null, "", T0), entry("S1", "a2", T0), entry("S2", "b1", T0),
                        entry("S3", "", T0));
        assertThat(reconciles()).as("S1 on the first stream, S2 and S3 on the second")
                .containsExactly("ReconcileScope", "ReconcileScope", "ReconcileScope");
        assertThat(deleted("P2")).isTrue();
        assertThat(deleted("P6")).isTrue();
        assertThat(deleted("P9")).isTrue();

        // Twenty minutes later nothing is due: every scope is read from its cursor, S3 as ever, and none is reconciled.
        source.passes.add(pass(marker("S1", "a3"), marker("S2", "b2"), marker("S3", ""), connectionMarker()));
        source.now.updateAndGet(now -> now.plus(twentyMinutes));
        until(run, read -> read.getPasses() == 2);

        assertThat(source.since.get(2)).containsExactlyInAnyOrder(entry("S1", "a2", T0), entry("S2", "b1", T0));
        assertThat(reconciles()).isEmpty();
        assertThat(checkpoint()).containsExactly(entry(null, "", T0), entry("S1", "a3", T0), entry("S2", "b2", T0),
                entry("S3", "", T0));

        // The stream breaks and is opened again within the interval: still nothing is due.
        source.passes.add(breaking(java.time.Duration.ZERO, marker("S1", "a4")));
        source.passes.add(pass(marker("S1", "a5"), marker("S2", "b3"), marker("S3", ""), connectionMarker()));
        source.now.updateAndGet(now -> now.plus(twentyMinutes));
        until(run, read -> read.getPasses() == 3);

        assertThat(opened(3).getSinceList()).containsExactlyInAnyOrder(entry(null, "", T0),
                entry("S1", "a4", T0), entry("S2", "b2", T0), entry("S3", "", T0));
        assertThat(source.since.get(4)).containsExactlyInAnyOrder(entry("S1", "a4", T0), entry("S2", "b2", T0));
        assertThat(reconciles()).isEmpty();

        // An hour after the sweep began every scope is due in the same pass.
        Instant again = T0.plus(java.time.Duration.ofMinutes(70));
        source.passes.add(pass(pageIn("S1", "P1"), marker("S1", "a6"), marker("S2", "b4"), marker("S3", ""),
                connectionMarker()));
        source.now.updateAndGet(now -> now.plus(twentyMinutes));
        Run swept = until(run, read -> read.getPasses() == 4);

        assertThat(source.since.get(5)).isEmpty();
        assertThat(reconciles()).containsExactly("ReconcileScope", "ReconcileScope", "ReconcileScope");
        assertThat(checkpoint()).containsExactly(entry(null, "", again), entry("S1", "a6", again),
                entry("S2", "b4", again), entry("S3", "", again));
        assertThat(swept.getCursorsList()).containsExactlyInAnyOrder(entry(null, "", again),
                entry("S1", "a6", again), entry("S2", "b4", again), entry("S3", "", again));
        assertThat(deleted("P1")).isFalse();
        assertThat(deleted("P5")).as("not seen by the last sweep of S2").isTrue();
        core.stub.cancelRun(CancelRunRequest.newBuilder().setRunId(run).build());
    }
}
