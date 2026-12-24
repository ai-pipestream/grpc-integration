package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import ai.pipestream.integration.v1.WatchAck;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** The passes, sequences, acks and framing of {@link WatchStream}. */
class WatchStreamTest {

    private static final EntityRef SCOPE = EntityRef.newBuilder().setKind("space").setNativeId("S").build();
    private static final EntityRef A = scope("A");
    private static final EntityRef B = scope("B");
    private static final EntityRef C = scope("C");
    /** A scope whose markers carry no cursor. */
    private static final EntityRef N = scope("N");
    private static final Instant T0 = Instant.parse("2026-06-01T00:00:00Z");
    private static final long TWENTY_MINUTES = 20 * 60_000L;

    /** Frames the stream sent, and how it ended. */
    private static final class Frames implements StreamObserver<WatchChangesResponse> {
        final List<WatchChangesResponse> sent = new CopyOnWriteArrayList<>();
        final CountDownLatch ended = new CountDownLatch(1);
        volatile Throwable error;

        @Override
        public void onNext(WatchChangesResponse response) {
            sent.add(response);
        }

        @Override
        public void onError(Throwable t) {
            error = t;
            ended.countDown();
        }

        @Override
        public void onCompleted() {
            ended.countDown();
        }

        List<PassCompleted> passes() {
            return sent.stream().filter(r -> r.getEvent().hasPassCompleted())
                    .map(r -> r.getEvent().getPassCompleted()).toList();
        }

        /** Whether each scope marker sent before the {@code pass}th pass_completed carried full_sweep_at. */
        List<Boolean> fullSweepOfMarkers(int pass) {
            return markers(pass).stream().map(ScopeCompleted::hasFullSweepAt).toList();
        }

        /** The native ids of the scopes whose marker of the {@code pass}th pass carried full_sweep_at. */
        List<String> fullSweeps(int pass) {
            return markers(pass).stream().filter(ScopeCompleted::hasFullSweepAt)
                    .map(marker -> marker.getScope().getNativeId()).toList();
        }

        /** The full_sweep_at of the markers of the {@code pass}th pass that carried one, each once. */
        Set<Instant> sweptAt(int pass) {
            return markers(pass).stream().filter(ScopeCompleted::hasFullSweepAt)
                    .map(marker -> instant(marker.getFullSweepAt())).collect(Collectors.toSet());
        }

        /** The sweep cursor of every scope_progress sent, in order. */
        List<String> progress() {
            return sent.stream().filter(frame -> frame.getEvent().hasScopeProgress())
                    .map(frame -> frame.getEvent().getScopeProgress().getCursor()).toList();
        }

        private List<ScopeCompleted> markers(int pass) {
            List<ScopeCompleted> markers = new ArrayList<>();
            int completed = 0;
            for (WatchChangesResponse frame : sent) {
                if (frame.getEvent().hasPassCompleted()) {
                    completed++;
                } else if (frame.getEvent().hasScopeCompleted() && completed == pass - 1) {
                    markers.add(frame.getEvent().getScopeCompleted());
                }
            }
            return markers;
        }
    }

    /** A clock the test moves. */
    private static final class Clock implements InstantSource {
        final AtomicReference<Instant> now = new AtomicReference<>(T0);

        @Override
        public Instant instant() {
            return now.get();
        }
    }

    /**
     * Sweeps its scopes as a connector does, each from its cursor or in full without one, and sends a
     * marker with the scope's next cursor and the time its sweep ended, then the connection-level
     * marker. Every marker it sends carries a full_sweep_at of its own, which a connector never sets.
     */
    private static final class Sweeps implements WatchSource {
        final Clock clock;
        final List<EntityRef> scopes = new CopyOnWriteArrayList<>();
        /** The scopes whose sweep sends no marker. */
        final Set<EntityRef> failing = ConcurrentHashMap.newKeySet();
        /** The scopes whose marker says the cursor had expired. */
        final Set<EntityRef> reswept = ConcurrentHashMap.newKeySet();
        /** The scopes the next pass starts over: an empty cursor on the marker and in the pass_completed. */
        final Set<EntityRef> startingOver = ConcurrentHashMap.newKeySet();
        /** How long the sweep of one scope takes on the clock. */
        volatile Duration sweepTime = Duration.ZERO;
        final List<List<ScopeCursor>> since = new CopyOnWriteArrayList<>();
        final List<Trigger> triggers = new CopyOnWriteArrayList<>();
        final AtomicBoolean requested = new AtomicBoolean();
        /** How often the stream asked for a pass request since the last pass began. */
        final AtomicInteger asked = new AtomicInteger();
        /** Whether the connection-level marker carries a cursor. */
        volatile boolean connectionCursor;
        /** Whether the cursors of the scopes come with the pass_completed, not with their markers. */
        volatile boolean cursorsAtTheEnd;
        /** The scopes whose sweep sends its progress. */
        final Set<EntityRef> progressing = ConcurrentHashMap.newKeySet();

        Sweeps(Clock clock) {
            this.clock = clock;
        }

        @Override
        public PassCompleted pass(List<ScopeCursor> from, Trigger trigger, Consumer<ExtractEvent> send,
                BooleanSupplier ended) {
            asked.set(0);
            since.add(from);
            triggers.add(trigger);
            Timestamp never = timestamp(Instant.EPOCH);
            PassCompleted.Builder completed = PassCompleted.newBuilder();
            for (EntityRef scope : scopes) {
                if (progressing.contains(scope)) {
                    send.accept(progress(scope, "p" + since.size()));
                }
                if (failing.contains(scope)) {
                    continue;
                }
                clock.now.updateAndGet(now -> now.plus(sweepTime));
                String next = scope.getNativeId() + since.size();
                ScopeCompleted.Builder marker = ScopeCompleted.newBuilder().setScope(scope)
                        .setCompletedAt(timestamp(clock.instant())).setFullSweepAt(never)
                        .setReswept(reswept.contains(scope));
                if (startingOver.contains(scope)) {
                    completed.addCursors(ScopeCursor.newBuilder().setScope(scope));
                } else if (cursorsAtTheEnd) {
                    completed.addCursors(ScopeCursor.newBuilder().setScope(scope).setCursor(next));
                } else if (!scope.equals(N)) {
                    marker.setCursor(next);
                }
                send.accept(ExtractEvent.newBuilder().setScopeCompleted(marker).build());
            }
            if (connectionCursor) {
                send.accept(ExtractEvent.newBuilder().setScopeCompleted(ScopeCompleted.newBuilder()
                        .setCompletedAt(timestamp(clock.instant())).setFullSweepAt(never)
                        .setCursor("w" + since.size())).build());
            }
            return completed.setCompletedAt(timestamp(clock.instant())).build();
        }

        @Override
        public boolean takePassRequest() {
            asked.incrementAndGet();
            return requested.getAndSet(false);
        }
    }

    /** A stream over {@link Sweeps} under a clock the test moves. */
    private static final class Watch {
        final Clock clock = new Clock();
        final Frames frames = new Frames();
        final Sweeps source = new Sweeps(clock);
        /** The open the source was made for. */
        final AtomicReference<WatchOpen> opened = new AtomicReference<>();
        final WatchStream stream = new WatchStream(frames, open -> {
            opened.set(open);
            return source;
        }, t -> t instanceof StatusRuntimeException s ? s : Status.INTERNAL.withCause(t).asRuntimeException(),
                Duration.ofMinutes(15), clock);

        Watch(EntityRef... scopes) {
            source.scopes.addAll(List.of(scopes));
        }

        void open(WatchOpen.Builder open) {
            stream.onNext(WatchStreamTest.open(open));
        }

        /** Waits until the stream has sent that many passes and waits for the next. */
        void passed(int passes) throws InterruptedException {
            await(() -> frames.passes().size() == passes && source.asked.get() > 0);
        }

        /** Moves the clock and has the stream look at it. */
        void advance(Duration by) {
            clock.now.updateAndGet(now -> now.plus(by));
            wake();
        }

        /** Has the source ask for a pass. */
        void request() {
            source.requested.set(true);
            wake();
        }

        private void wake() {
            stream.onNext(WatchChangesRequest.newBuilder().setAck(WatchAck.newBuilder()
                    .setThroughSequence(frames.sent.size())).build());
        }

        void end() throws InterruptedException {
            stream.onCompleted();
            assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(frames.error).isNull();
        }
    }

    private static ExtractEvent progress(EntityRef scope, String cursor) {
        return ExtractEvent.newBuilder().setScopeProgress(ScopeProgress.newBuilder().setScope(scope)
                .setCursor(cursor)).build();
    }

    private static EntityRef scope(String nativeId) {
        return EntityRef.newBuilder().setKind("space").setNativeId(nativeId).build();
    }

    private static Timestamp timestamp(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

    private static Instant instant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }

    /** The entry of a scope, connection-wide without one: its cursor and the time of its full sweep, or none. */
    private static ScopeCursor cursor(EntityRef scope, String value, Instant fullSweepAt) {
        ScopeCursor.Builder cursor = ScopeCursor.newBuilder().setCursor(value);
        if (scope != null) {
            cursor.setScope(scope);
        }
        if (fullSweepAt != null) {
            cursor.setFullSweepAt(timestamp(fullSweepAt));
        }
        return cursor.build();
    }

    /** One change and a cursor per pass; records what each pass started from. */
    private static final class Passes implements WatchSource {
        final List<List<ScopeCursor>> since = new CopyOnWriteArrayList<>();
        final List<Trigger> triggers = new CopyOnWriteArrayList<>();
        final AtomicBoolean requested = new AtomicBoolean();
        final AtomicInteger closed = new AtomicInteger();
        volatile List<ScopeCompleted> markers = List.of();
        Events events;

        @Override
        public PassCompleted pass(List<ScopeCursor> from, Trigger trigger, Consumer<ExtractEvent> send,
                BooleanSupplier ended) {
            since.add(from);
            triggers.add(trigger);
            send.accept(ExtractEvent.newBuilder().setChange(Change.getDefaultInstance()).build());
            markers.forEach(marker -> send.accept(ExtractEvent.newBuilder().setScopeCompleted(marker).build()));
            return PassCompleted.newBuilder().setFull(from.isEmpty())
                    .setCompletedAt(Timestamp.newBuilder().setSeconds(Instant.now().getEpochSecond()))
                    .addCursors(ScopeCursor.newBuilder().setScope(SCOPE).setCursor("c" + since.size())).build();
        }

        @Override
        public Events events() {
            return events;
        }

        @Override
        public boolean takePassRequest() {
            return requested.getAndSet(false);
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }

    private static WatchChangesRequest open(WatchOpen.Builder open) {
        return WatchChangesRequest.newBuilder().setOpen(open).build();
    }

    private static WatchOpen.Builder polling(long millis) {
        return WatchOpen.newBuilder().setPollInterval(com.google.protobuf.Duration.newBuilder()
                .setSeconds(millis / 1000).setNanos((int) (millis % 1000) * 1_000_000));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        for (int i = 0; i < 500 && !condition.getAsBoolean(); i++) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    private static WatchStream stream(Frames frames, WatchSource source) {
        return new WatchStream(frames, open -> source, t -> t instanceof StatusRuntimeException s ? s
                : Status.INTERNAL.withCause(t).asRuntimeException(), Duration.ofMinutes(15),
                InstantSource.system());
    }

    @Test
    void aFullPassAtStartThenTimerPassesFromItsCursorsInSequence() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        WatchStream stream = stream(frames, source);

        stream.onNext(open(polling(20)));
        await(() -> frames.passes().size() >= 2);
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(frames.error).isNull();
        assertThat(source.since.get(0)).isEmpty();
        assertThat(source.since.get(1)).extracting(ScopeCursor::getCursor).containsExactly("c1");
        assertThat(source.triggers.subList(0, 2)).containsExactly(WatchSource.Trigger.START,
                WatchSource.Trigger.TIMER);
        assertThat(frames.passes().get(0).getPass()).isEqualTo(1);
        assertThat(frames.passes().get(1).getPass()).isEqualTo(2);
        List<Long> sequences = new ArrayList<>(frames.sent.stream().map(WatchChangesResponse::getSequence).toList());
        for (int i = 0; i < sequences.size(); i++) {
            assertThat(sequences.get(i)).isEqualTo(i + 1L);
        }
    }

    @Test
    void theNextPassStartsFromTheCursorsOfTheMarkersAndTheLastFrameOfThePassBefore() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        EntityRef other = SCOPE.toBuilder().setNativeId("T").build();
        source.markers = List.of(
                ScopeCompleted.newBuilder().setScope(SCOPE).setCursor("replaced").build(),
                ScopeCompleted.newBuilder().setScope(other).setCursor("t1").build(),
                ScopeCompleted.newBuilder().setScope(SCOPE.toBuilder().setNativeId("U")).build(),
                ScopeCompleted.newBuilder().setCursor("w1").build());
        WatchStream stream = stream(frames, source);

        stream.onNext(open(polling(20)));
        await(() -> frames.passes().size() >= 2);
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(frames.fullSweepOfMarkers(1)).containsExactly(true, true, true, true);
        assertThat(frames.sweptAt(1)).hasSize(1);
        Instant swept = frames.sweptAt(1).iterator().next();
        assertThat(source.since.get(1)).containsExactlyInAnyOrder(cursor(SCOPE, "c1", swept),
                cursor(other, "t1", swept), cursor(null, "w1", swept));
        assertThat(frames.fullSweepOfMarkers(2)).containsExactly(false, false, false, false);
    }

    private static List<ScopeCompleted> twoMarkers() {
        return List.of(ScopeCompleted.newBuilder().setScope(SCOPE).setCursor("s1").addEnumeratedKinds("page").build(),
                ScopeCompleted.newBuilder().addEnumeratedKinds("space").build());
    }

    private static com.google.protobuf.Duration anHour() {
        return com.google.protobuf.Duration.newBuilder().setSeconds(3600).build();
    }

    @Test
    void theMarkerOfAScopeTheStreamHoldsNothingForCarriesTheTimeOfItsFullSweep() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        source.markers = twoMarkers();
        WatchStream stream = stream(frames, source);
        Instant before = Instant.now();

        stream.onNext(open(polling(20).setFullPassInterval(anHour())));
        await(() -> frames.passes().size() >= 2);
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(source.since.get(0)).isEmpty();
        assertThat(frames.fullSweepOfMarkers(1)).containsExactly(true, true);
        assertThat(frames.sweptAt(1)).singleElement().matches(at -> !at.isBefore(before) && !at.isAfter(Instant.now()));
        assertThat(source.since.get(1)).extracting(ScopeCursor::getScope).containsExactly(SCOPE);
        assertThat(frames.fullSweepOfMarkers(2)).containsExactly(false, false);
        ScopeCompleted first = frames.sent.stream().filter(frame -> frame.getEvent().hasScopeCompleted())
                .findFirst().orElseThrow().getEvent().getScopeCompleted();
        assertThat(first.toBuilder().clearFullSweepAt().build()).isEqualTo(twoMarkers().getFirst());
    }

    @Test
    void afterAnUnbrokenFirstPassEveryScopeHoldsTheTimeThePassStartedAndAllAreDueInTheSameLaterPass()
            throws Exception {
        Watch watch = new Watch(A, B, N);
        watch.source.connectionCursor = true;
        watch.source.sweepTime = Duration.ofMinutes(5);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()));
        watch.passed(1);
        watch.source.sweepTime = Duration.ZERO;
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(24));
        watch.passed(3);
        watch.advance(Duration.ofMinutes(1));
        watch.request();
        watch.passed(4);
        watch.end();

        assertThat(watch.source.since.get(0)).isEmpty();
        assertThat(watch.frames.fullSweeps(1)).containsExactly("A", "B", "N", "");
        assertThat(watch.frames.sweptAt(1)).containsExactly(T0);
        assertThat(watch.source.since.get(1)).containsExactlyInAnyOrder(cursor(A, "A1", T0), cursor(B, "B1", T0),
                cursor(null, "w1", T0));
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
        assertThat(watch.source.since.get(2)).containsExactlyInAnyOrder(cursor(A, "A2", T0), cursor(B, "B2", T0),
                cursor(null, "w2", T0));
        assertThat(watch.frames.fullSweeps(3)).as("59 minutes after the pass started").isEmpty();
        assertThat(watch.source.since.get(3)).as("an hour after the pass started").isEmpty();
        assertThat(watch.frames.fullSweeps(4)).containsExactly("A", "B", "N", "");
        assertThat(watch.frames.sweptAt(4)).containsExactly(T0.plus(Duration.ofMinutes(60)));
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START, WatchSource.Trigger.TIMER,
                WatchSource.Trigger.TIMER, WatchSource.Trigger.FULL_INTERVAL);
    }

    @Test
    void aCursorOfTheOpenWithNoFullSweepTimeIsLeftOutUnderAFullPassInterval() throws Exception {
        Watch watch = new Watch(A, B);
        ScopeCursor swept = cursor(B, "b0", T0.minus(Duration.ofMinutes(5)));

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).addSince(cursor(A, "a0", null))
                .addSince(swept));
        watch.passed(1);
        watch.end();

        assertThat(watch.source.since).containsExactly(List.of(swept));
        assertThat(watch.frames.fullSweeps(1)).containsExactly("A");
    }

    @Test
    void aScopeSweptInFullWithinTheFullPassIntervalIsReadFromTheCursorOfTheOpen() throws Exception {
        Watch watch = new Watch(A);
        ScopeCursor stored = cursor(A, "a0", T0.minus(Duration.ofMinutes(59)));

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).addSince(stored));
        watch.passed(1);
        watch.end();

        assertThat(watch.source.since).containsExactly(List.of(stored));
        assertThat(watch.frames.fullSweeps(1)).isEmpty();
    }

    @Test
    void aScopeSweptWhileOthersAreNotDueTakesTheirEarliestTimeSoAllFallDueTogether() throws Exception {
        Watch watch = new Watch(A, B, C);
        Instant earlier = T0.minus(Duration.ofMinutes(30));
        Instant later = T0.minus(Duration.ofMinutes(10));

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour())
                .addSince(cursor(A, "a0", T0.minus(Duration.ofMinutes(50)))).addSince(cursor(B, "b0", later))
                .addSince(cursor(C, "c0", earlier)));
        for (int pass = 1; pass < 3; pass++) {
            watch.passed(pass);
            watch.advance(Duration.ofMinutes(20));
        }
        watch.passed(3);
        watch.end();

        assertThat(watch.source.since.get(0)).containsExactly(cursor(A, "a0", T0.minus(Duration.ofMinutes(50))),
                cursor(B, "b0", later), cursor(C, "c0", earlier));
        assertThat(watch.frames.fullSweeps(1)).isEmpty();
        assertThat(watch.source.since.get(1)).containsExactly(cursor(B, "B1", later), cursor(C, "C1", earlier));
        assertThat(watch.frames.fullSweeps(2)).containsExactly("A");
        assertThat(watch.frames.sweptAt(2)).containsExactly(earlier);
        assertThat(watch.source.since.get(2)).as("A and C are due together, B takes their time").isEqualTo(
                List.of(cursor(B, "B2", later)));
        assertThat(watch.frames.fullSweeps(3)).containsExactly("A", "C");
        assertThat(watch.frames.sweptAt(3)).containsExactly(later);
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START,
                WatchSource.Trigger.FULL_INTERVAL, WatchSource.Trigger.FULL_INTERVAL);
    }

    @Test
    void aFullSweepThatBrokeGoesOnWithItsTimeAndItsScopesAreDueInTheSameLaterPass() throws Exception {
        Watch watch = new Watch(A, B, C, N);
        Instant begun = T0.minus(Duration.ofMinutes(5));
        ScopeCursor finished = cursor(A, "a1", begun);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).addSince(finished));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(34));
        watch.passed(3);
        watch.advance(Duration.ofMinutes(1));
        watch.request();
        watch.passed(4);
        watch.end();

        assertThat(watch.source.since.get(0)).containsExactly(finished);
        assertThat(watch.frames.fullSweeps(1)).containsExactly("B", "C", "N");
        assertThat(watch.frames.sweptAt(1)).containsExactly(begun);
        assertThat(watch.source.since.get(1)).containsExactlyInAnyOrder(cursor(A, "A1", begun),
                cursor(B, "B1", begun), cursor(C, "C1", begun));
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
        assertThat(watch.frames.fullSweeps(3)).as("59 minutes after the full sweep began").isEmpty();
        assertThat(watch.source.since.get(3)).as("an hour after the full sweep began").isEmpty();
        assertThat(watch.frames.fullSweeps(4)).containsExactly("A", "B", "C", "N");
        assertThat(watch.frames.sweptAt(4)).containsExactly(T0.plus(Duration.ofMinutes(55)));
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START, WatchSource.Trigger.TIMER,
                WatchSource.Trigger.TIMER, WatchSource.Trigger.FULL_INTERVAL);
    }

    /** The entry with a sweep that goes on. */
    private static ScopeCursor sweeping(ScopeCursor entry, String sweepCursor) {
        return entry.toBuilder().setSweepCursor(sweepCursor).setSweepBeginPosition(7).build();
    }

    /** What a source is given for a scope whose sweep goes on. */
    private static ScopeCursor goingOn(ScopeCursor entry, String sweepCursor) {
        return entry.toBuilder().setSweepCursor(sweepCursor).build();
    }

    @Test
    void theProgressOfAFullSweepCarriesItsTimeAndTheSweepGoesOnWithItOnTheNextStream() throws Exception {
        Watch first = new Watch(A, B);
        first.source.progressing.addAll(List.of(A, B));
        first.source.failing.add(B);
        first.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()));
        first.passed(1);
        first.end();
        assertThat(first.frames.progress()).containsExactly("full_sweep_at=" + T0 + ";p1",
                "full_sweep_at=" + T0 + ";p1");

        Watch next = new Watch(A, B, C);
        next.source.progressing.add(B);
        next.clock.now.set(T0.plus(Duration.ofMinutes(30)));
        next.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour())
                .addSince(sweeping(cursor(B, "b0", T0.minus(Duration.ofHours(2))), first.frames.progress().get(1))));
        next.passed(1);
        next.advance(Duration.ofMinutes(20));
        next.passed(2);
        next.advance(Duration.ofMinutes(20));
        next.passed(3);
        next.end();

        assertThat(next.opened.get().getSinceList()).extracting(ScopeCursor::getSweepCursor).containsExactly("p1");
        assertThat(next.source.since.get(0)).as("a full sweep starts over in full")
                .containsExactly(goingOn(cursor(B, "", null), "p1"));
        assertThat(next.frames.progress().getFirst()).isEqualTo("full_sweep_at=" + T0 + ";p1");
        assertThat(next.frames.fullSweeps(1)).containsExactly("A", "B", "C");
        assertThat(next.frames.sweptAt(1)).as("the time the sweep of B began with").containsExactly(T0);
        assertThat(next.source.since.get(1)).as("the sweep goes on once").containsExactlyInAnyOrder(
                cursor(A, "A1", T0), cursor(B, "B1", T0), cursor(C, "C1", T0));
        assertThat(next.source.since.get(2)).as("an hour after the sweep began").isEmpty();
    }

    @Test
    void aSweepFromACursorThatGoesOnKeepsTheCursorAndItsMarkerIsNotDatedDueOrNot() throws Exception {
        Watch watch = new Watch(A, B);
        watch.source.progressing.addAll(List.of(A, B));
        ScopeCursor recent = cursor(A, "a0", T0.minus(Duration.ofMinutes(5)));
        ScopeCursor due = cursor(B, "b0", T0.minus(Duration.ofHours(2)));

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).addSince(sweeping(recent, "p"))
                .addSince(sweeping(due, "q")));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.end();

        assertThat(watch.source.since.get(0)).containsExactlyInAnyOrder(goingOn(recent, "p"),
                goingOn(cursor(B, "", null), "q"));
        assertThat(watch.frames.fullSweeps(1)).isEmpty();
        assertThat(watch.frames.progress().subList(0, 2)).containsExactly("p1", "p1");
        assertThat(watch.frames.fullSweeps(2)).as("due since before the stream").containsExactly("B");
    }

    @Test
    void aSweepOfAScopeWithNothingElseHeldIsAFullOneDatedByWhenItStarted() throws Exception {
        Watch watch = new Watch();
        Instant started = T0.minus(Duration.ofMinutes(10));
        Passes source = new Passes();
        source.markers = List.of(ScopeCompleted.newBuilder().setScope(A).setStartedAt(timestamp(started))
                .setCursor("a1").build());
        WatchStream stream = new WatchStream(watch.frames, open -> source,
                t -> Status.INTERNAL.withCause(t).asRuntimeException(), Duration.ofMinutes(15), watch.clock);

        stream.onNext(open(polling(TWENTY_MINUTES).addSince(sweeping(cursor(A, "", null), "p"))));
        await(() -> watch.frames.passes().size() == 1);
        stream.onCompleted();

        assertThat(source.since.getFirst()).containsExactly(goingOn(cursor(A, "", null), "p"));
        assertThat(watch.frames.sweptAt(1)).containsExactly(started);
    }

    @Test
    void anOpenWithASweepCursorDatedWithNoTimeIsRefused() throws Exception {
        Watch watch = new Watch(A);

        watch.open(polling(TWENTY_MINUTES).addSince(sweeping(cursor(A, "", null), "full_sweep_at=soon;p")));

        assertThat(watch.frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(Status.fromThrowable(watch.frames.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(SweepCursors.own(List.of(cursor(A, "a", null), sweeping(cursor(B, "", null),
                SweepCursors.dated("x;y", timestamp(T0)))))).containsExactly(cursor(A, "a", null),
                        sweeping(cursor(B, "", null), "x;y"));
        assertThat(SweepCursors.dated("", timestamp(T0))).isEmpty();
    }

    @Test
    void aScopeWhoseSweepSentNoMarkerAndANewScopeAreSweptInTheNextPassWithTheTimeOfTheOthers() throws Exception {
        Watch watch = new Watch(A, B);
        watch.source.failing.add(B);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()));
        watch.passed(1);
        watch.source.failing.clear();
        watch.source.scopes.add(C);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(3);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(4);
        watch.end();

        assertThat(watch.source.since.get(0)).isEmpty();
        assertThat(watch.frames.fullSweeps(1)).containsExactly("A");
        assertThat(watch.source.since.get(1)).containsExactly(cursor(A, "A1", T0));
        assertThat(watch.frames.fullSweeps(2)).containsExactly("B", "C");
        assertThat(watch.frames.sweptAt(2)).containsExactly(T0);
        assertThat(watch.source.since.get(2)).containsExactlyInAnyOrder(cursor(A, "A2", T0), cursor(B, "B2", T0),
                cursor(C, "C2", T0));
        assertThat(watch.frames.fullSweeps(3)).isEmpty();
        assertThat(watch.source.since.get(3)).isEmpty();
        assertThat(watch.frames.fullSweeps(4)).containsExactly("A", "B", "C");
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START, WatchSource.Trigger.TIMER,
                WatchSource.Trigger.TIMER, WatchSource.Trigger.FULL_INTERVAL);
    }

    @Test
    void theConnectionLevelSweepIsDueByTheConnectionWideEntryAndItsTime() throws Exception {
        Watch watch = new Watch(A);
        watch.source.connectionCursor = true;

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour())
                .addSince(cursor(null, "w0", T0.minus(Duration.ofHours(2))))
                .addSince(cursor(A, "a0", T0.minus(Duration.ofMinutes(1)))));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.end();

        Instant held = T0.minus(Duration.ofMinutes(1));
        assertThat(watch.source.since.get(0)).containsExactly(cursor(A, "a0", held));
        assertThat(watch.frames.fullSweeps(1)).containsExactly("");
        assertThat(watch.source.since.get(1)).containsExactlyInAnyOrder(cursor(A, "A1", held),
                cursor(null, "w1", held));
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
    }

    @Test
    void aScopeWithoutACursorIsDatedInItsFirstPassAndWhenItsTimeIsDueAndNotInBetween() throws Exception {
        Watch watch = new Watch(A, N);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()));
        for (int pass = 1; pass < 4; pass++) {
            watch.passed(pass);
            watch.advance(Duration.ofMinutes(20));
        }
        watch.passed(4);
        watch.end();

        assertThat(watch.frames.fullSweeps(1)).containsExactly("A", "N");
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
        assertThat(watch.frames.fullSweeps(3)).isEmpty();
        assertThat(watch.frames.fullSweeps(4)).containsExactly("A", "N");
        assertThat(watch.source.since).containsExactly(List.of(), List.of(cursor(A, "A1", T0)),
                List.of(cursor(A, "A2", T0)), List.of());
    }

    @Test
    void aStreamOpenedWithTheTimeOfAScopeWithoutACursorDatesItsMarkerOnlyOnceTheTimeIsDue() throws Exception {
        Watch watch = new Watch(A, N);
        watch.source.connectionCursor = true;
        Instant swept = T0.minus(Duration.ofMinutes(30));
        ScopeCursor held = cursor(A, "a0", swept);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).addSince(cursor(N, "", swept))
                .addSince(held).addSince(cursor(null, "", swept)));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(3);
        watch.end();

        assertThat(watch.opened.get().getSinceList()).as("what the source is made for").containsExactly(held);
        assertThat(watch.source.since.get(0)).containsExactly(held);
        assertThat(watch.frames.fullSweeps(1)).isEmpty();
        assertThat(watch.source.since.get(1)).containsExactlyInAnyOrder(cursor(A, "A1", swept),
                cursor(null, "w1", swept));
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
        assertThat(watch.source.since.get(2)).isEmpty();
        assertThat(watch.frames.fullSweeps(3)).containsExactly("A", "N", "");
        assertThat(watch.frames.sweptAt(3)).containsExactly(T0.plus(Duration.ofMinutes(40)));
    }

    @Test
    void aDueScopeWhoseMarkerCarriesNoCursorKeepsTheCursorItHadBesideItsNewTime() throws Exception {
        Watch watch = new Watch(N);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour())
                .addSince(cursor(N, "n0", T0.minus(Duration.ofHours(2)))));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.end();

        assertThat(watch.source.since).containsExactly(List.of(), List.of(cursor(N, "n0", T0)));
        assertThat(watch.frames.fullSweeps(1)).containsExactly("N");
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
    }

    @Test
    void aCursorThatStartsItsScopeOverMakesTheScopeDueAndItsNextMarkerDated() throws Exception {
        Watch watch = new Watch(A, B);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()));
        watch.passed(1);
        watch.source.startingOver.add(A);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(3);
        watch.source.startingOver.clear();
        watch.advance(Duration.ofMinutes(20));
        watch.passed(4);
        watch.end();

        assertThat(watch.frames.fullSweeps(1)).containsExactly("A", "B");
        assertThat(watch.source.since.get(1)).containsExactlyInAnyOrder(cursor(A, "A1", T0), cursor(B, "B1", T0));
        assertThat(watch.frames.fullSweeps(2)).as("the pass that starts A over read it from its cursor").isEmpty();
        assertThat(watch.source.since.get(2)).containsExactly(cursor(B, "B2", T0));
        assertThat(watch.frames.fullSweeps(3)).as("started over again in the pass that swept it").containsExactly("A");
        assertThat(watch.frames.sweptAt(3)).containsExactly(T0);
        assertThat(watch.source.since.get(3)).isEmpty();
        assertThat(watch.frames.fullSweeps(4)).containsExactly("A", "B");
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START, WatchSource.Trigger.TIMER,
                WatchSource.Trigger.TIMER, WatchSource.Trigger.FULL_INTERVAL);
    }

    @Test
    void withoutAFullPassIntervalAScopeIsSweptInFullAndDatedOnlyWhileTheStreamHoldsNothingForIt() throws Exception {
        Watch watch = new Watch(A, N);

        watch.open(polling(TWENTY_MINUTES).addSince(cursor(A, "a0", null)));
        watch.passed(1);
        watch.source.scopes.add(B);
        watch.advance(Duration.ofDays(3650));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(3);
        watch.end();

        Instant appeared = T0.plus(Duration.ofDays(3650));
        assertThat(watch.source.since.get(0)).containsExactly(cursor(A, "a0", null));
        assertThat(watch.frames.fullSweeps(1)).containsExactly("N");
        assertThat(watch.frames.sweptAt(1)).containsExactly(T0);
        assertThat(watch.source.since.get(1)).containsExactly(cursor(A, "A1", null));
        assertThat(watch.frames.fullSweeps(2)).containsExactly("B");
        assertThat(watch.frames.sweptAt(2)).as("the time N holds").containsExactly(T0);
        assertThat(appeared).isAfter(T0);
        assertThat(watch.source.since.get(2)).containsExactlyInAnyOrder(cursor(A, "A2", null),
                cursor(B, "B2", T0));
        assertThat(watch.frames.fullSweeps(3)).isEmpty();
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START, WatchSource.Trigger.TIMER,
                WatchSource.Trigger.TIMER);
    }

    @Test
    void aCursorWhoseScopeIsGoneIsLeftOutOnceAndNoLaterPassIsAFullIntervalPass() throws Exception {
        Watch watch = new Watch(A);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).setSkipInitialPass(true)
                .addSince(cursor(C, "gone", T0.minus(Duration.ofHours(2)))).addSince(cursor(A, "a0", T0)));
        watch.passed(0);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.end();

        assertThat(watch.source.since).containsExactly(List.of(cursor(A, "a0", T0)),
                List.of(cursor(A, "A1", T0)));
        assertThat(watch.frames.fullSweeps(1)).isEmpty();
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.FULL_INTERVAL,
                WatchSource.Trigger.TIMER);
    }

    @Test
    void aClockSetBackMakesNoScopeDueBeforeItsTimeAndTheIntervalHavePassed() throws Exception {
        Watch watch = new Watch(A);

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()).addSince(cursor(A, "a0", T0)));
        watch.passed(1);
        watch.advance(Duration.ofHours(-2));
        watch.request();
        watch.passed(2);
        watch.advance(Duration.ofHours(3));
        watch.passed(3);
        watch.end();

        assertThat(watch.source.since).containsExactly(List.of(cursor(A, "a0", T0)),
                List.of(cursor(A, "A1", T0)), List.of());
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
        assertThat(watch.frames.fullSweeps(3)).containsExactly("A");
        assertThat(watch.source.triggers).containsExactly(WatchSource.Trigger.START,
                WatchSource.Trigger.REQUESTED, WatchSource.Trigger.FULL_INTERVAL);
    }

    @Test
    void theCursorAPassEndsWithKeepsTheTimeOfItsScopesFullSweepInThatPassAndLater() throws Exception {
        Watch watch = new Watch(A);
        watch.source.cursorsAtTheEnd = true;

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour()));
        watch.passed(1);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.advance(Duration.ofMinutes(20));
        watch.passed(3);
        watch.end();

        assertThat(watch.source.since).containsExactly(List.of(), List.of(cursor(A, "A1", T0)),
                List.of(cursor(A, "A2", T0)));
        assertThat(watch.frames.fullSweeps(1)).containsExactly("A");
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
    }

    @Test
    void aResweptMarkerCarriesTheTimeOfThePassWhichItsScopeTakes() throws Exception {
        Watch watch = new Watch(A, B);
        watch.source.reswept.add(A);
        Instant earlier = T0.minus(Duration.ofMinutes(30));

        watch.open(polling(TWENTY_MINUTES).setFullPassInterval(anHour())
                .addSince(cursor(A, "a0", T0.minus(Duration.ofMinutes(10)))).addSince(cursor(B, "b0", earlier)));
        watch.passed(1);
        watch.source.reswept.clear();
        watch.advance(Duration.ofMinutes(20));
        watch.passed(2);
        watch.end();

        assertThat(watch.frames.fullSweeps(1)).containsExactly("A");
        assertThat(watch.frames.sweptAt(1)).containsExactly(earlier);
        assertThat(watch.source.since.get(1)).containsExactlyInAnyOrder(cursor(A, "A1", earlier),
                cursor(B, "B1", earlier));
        assertThat(watch.frames.fullSweeps(2)).isEmpty();
    }

    @Test
    void anEntryOfTheOpenWithAnEmptyCursorIsNotGivenToTheSourceAndWithNoTimeItsScopeIsDue() throws Exception {
        Watch watch = new Watch(A, B);
        ScopeCursor held = cursor(B, "b0", null);

        watch.open(polling(TWENTY_MINUTES).addSince(cursor(A, "", null)).addSince(held));
        watch.passed(1);
        watch.end();

        assertThat(watch.opened.get().getSinceList()).containsExactly(held);
        assertThat(watch.source.since).containsExactly(List.of(held));
        assertThat(watch.frames.fullSweeps(1)).containsExactly("A");
    }

    @Test
    void anOpenWithAFullSweepTimeThatIsNoTimeIsRefused() throws Exception {
        Frames frames = new Frames();
        WatchStream stream = stream(frames, new Passes());

        stream.onNext(open(polling(20).addSince(ScopeCursor.newBuilder().setScope(SCOPE).setCursor("c0")
                .setFullSweepAt(Timestamp.newBuilder().setSeconds(Long.MAX_VALUE)))));

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(Status.fromThrowable(frames.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aMarkerSentBetweenPassesCarriesNoFullSweep() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        source.markers = twoMarkers();
        AtomicBoolean drained = new AtomicBoolean();
        source.events = new WatchSource.Events() {
            @Override
            public Duration interval() {
                return Duration.ofMillis(10);
            }

            @Override
            public void drain(WatchSource.Sink sink) {
                if (!drained.getAndSet(true)) {
                    sink.send(ExtractEvent.newBuilder().setScopeCompleted(twoMarkers().getFirst()).build());
                }
            }

            @Override
            public void acknowledge(long through) {
            }

            @Override
            public boolean acknowledgeable(long through) {
                return false;
            }
        };
        WatchStream stream = stream(frames, source);

        stream.onNext(open(polling(60_000)));
        await(() -> frames.passes().size() == 1 && frames.fullSweepOfMarkers(2).size() == 1);
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(frames.fullSweepOfMarkers(1)).containsExactly(true, true);
        assertThat(frames.fullSweepOfMarkers(2)).containsExactly(false);
    }

    @Test
    void aRequestedPassRunsAtOnceFromTheCursorsOfThePassBeforeAndTheSourceClosesAtTheEnd() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        WatchStream stream = stream(frames, source);

        stream.onNext(open(polling(3_600_000)));
        await(() -> frames.passes().size() == 1);
        source.requested.set(true);
        await(() -> frames.passes().size() == 2);
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(frames.error).isNull();
        assertThat(source.triggers).containsExactly(WatchSource.Trigger.START, WatchSource.Trigger.REQUESTED);
        assertThat(source.since.get(1)).extracting(ScopeCursor::getCursor).containsExactly("c1");
        assertThat(source.closed).hasValue(1);
    }

    @Test
    void anOpenThatSkipsTheInitialPassStartsWithEventsAndTheirAcksReachTheSource() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        List<Long> acknowledged = new CopyOnWriteArrayList<>();
        long[] sentAt = {0};
        source.events = new WatchSource.Events() {
            @Override
            public Duration interval() {
                return Duration.ofMillis(10);
            }

            @Override
            public void drain(WatchSource.Sink sink) {
                if (sentAt[0] == 0) {
                    sink.send(ExtractEvent.newBuilder().setChange(Change.getDefaultInstance()).build());
                    sentAt[0] = sink.sequence();
                }
            }

            @Override
            public void acknowledge(long through) {
                if (sentAt[0] > 0 && through >= sentAt[0] && acknowledged.isEmpty()) {
                    acknowledged.add(through);
                }
            }

            @Override
            public boolean acknowledgeable(long through) {
                return sentAt[0] > 0 && through >= sentAt[0] && acknowledged.isEmpty();
            }
        };
        WatchStream stream = stream(frames, source);

        stream.onNext(open(polling(60_000).setSkipInitialPass(true)));
        await(() -> !frames.sent.isEmpty());
        stream.onNext(WatchChangesRequest.newBuilder().setAck(WatchAck.newBuilder().setThroughSequence(1)).build());
        await(() -> !acknowledged.isEmpty());
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(source.since).isEmpty();
        assertThat(acknowledged).containsExactly(1L);
    }

    @Test
    void theLastAckReachesTheSourceWhenTheClientCompletesDuringDrain() throws Exception {
        Frames frames = new Frames();
        Passes source = new Passes();
        CountDownLatch finishDrain = new CountDownLatch(1);
        List<Long> flushed = new CopyOnWriteArrayList<>();
        source.events = new WatchSource.Events() {
            private long pending;

            @Override
            public Duration interval() {
                return Duration.ofHours(1);
            }

            @Override
            public void drain(WatchSource.Sink sink) throws InterruptedException {
                sink.send(ExtractEvent.newBuilder().setChange(Change.getDefaultInstance()).build());
                pending = sink.sequence();
                if (!finishDrain.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("test did not release the drain");
                }
            }

            @Override
            public void acknowledge(long through) {
                if (acknowledgeable(through)) {
                    flushed.add(through);
                    pending = 0;
                }
            }

            @Override
            public boolean acknowledgeable(long through) {
                return pending > 0 && through >= pending;
            }
        };
        WatchStream stream = stream(frames, source);
        try {
            stream.onNext(open(polling(60_000).setSkipInitialPass(true)));
            await(() -> !frames.sent.isEmpty());
            stream.onNext(WatchChangesRequest.newBuilder().setAck(WatchAck.newBuilder().setThroughSequence(1)).build());
            stream.onCompleted();
        } finally {
            finishDrain.countDown();
        }
        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(frames.error).isNull();
        assertThat(flushed).containsExactly(1L);
    }

    @Test
    void aSecondOpenOrAnAckPastTheLastSequenceEndsTheCall() throws Exception {
        Frames twice = new Frames();
        WatchStream stream = stream(twice, new Passes());
        stream.onNext(open(polling(60_000).setSkipInitialPass(true)));
        stream.onNext(open(polling(60_000)));
        assertThat(twice.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(Status.fromThrowable(twice.error).getDescription()).contains("sent once");

        Frames early = new Frames();
        WatchStream acking = stream(early, new Passes());
        acking.onNext(open(polling(60_000).setSkipInitialPass(true)));
        acking.onNext(WatchChangesRequest.newBuilder().setAck(WatchAck.newBuilder().setThroughSequence(5)).build());
        assertThat(early.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(Status.fromThrowable(early.error).getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void aSourceThatRefusesTheOpenEndsTheCallWithItsStatus() throws Exception {
        Frames frames = new Frames();
        WatchStream stream = new WatchStream(frames, open -> {
            throw Status.FAILED_PRECONDITION.withDescription("no").asRuntimeException();
        }, t -> (StatusRuntimeException) t, Duration.ofMinutes(15), InstantSource.system());

        stream.onNext(open(WatchOpen.newBuilder()));

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(Status.fromThrowable(frames.error).getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
    }
}
