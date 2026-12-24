package ai.pipestream.server;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExpiredCursorPolicy;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCompletedOrBuilder;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * One {@code ConnectorService.WatchChanges} call: a pass at start (unless the
 * open skips it), each poll interval and when the source asks for one
 * ({@link WatchSource#takePassRequest()}), and between passes the upstream
 * events of the connector's {@link WatchSource}.
 *
 * <p>The stream holds an entry per scope: its cursor, empty for a scope that
 * has none, and the time its last full sweep counts from
 * ({@code ScopeCursor.full_sweep_at}). With a full pass interval a scope is
 * due when the stream holds no entry for it, or one with no time or a time
 * the interval ago or longer; without one, when it holds no entry. A pass is
 * given the cursors of the scopes that are not due and nothing for the
 * others. The marker of a due scope, and one with {@code reswept}, carries
 * {@code full_sweep_at}: the earliest time of the entries that were not due
 * when the pass started, or the time the pass started when none has a time,
 * so the scopes of one full sweep hold one time. The entry of a marked scope
 * gets that time, on a stream without a full pass interval too. The marker
 * of a scope that is not due carries none.
 *
 * <p>A scope the open holds a {@code sweep_cursor} of goes on with that sweep
 * in the first pass, due or not. The progress of a full sweep is sent with
 * the time its marker would carry ({@link SweepCursors}), so the marker of a
 * full sweep that went on carries the time the sweep began with, and the
 * marker of any other sweep that went on carries none.
 *
 * <p>Frames carry increasing sequences; the caller's acks let the source
 * acknowledge its events upstream.
 */
public final class WatchStream implements StreamObserver<WatchChangesRequest> {

    /** The longest the stream sleeps before it looks at its acks and its caller again. */
    private static final Duration IDLE_CHECK = Duration.ofSeconds(1);

    private final StreamObserver<WatchChangesResponse> observer;
    private final Function<WatchOpen, WatchSource> sources;
    private final Function<Throwable, StatusRuntimeException> errors;
    private final Duration defaultPoll;
    private final InstantSource clock;
    private final Object wake = new Object();
    private final Object sendLock = new Object();
    private final AtomicLong sequence = new AtomicLong();
    private final AtomicLong acked = new AtomicLong();
    private final AtomicBoolean closed = new AtomicBoolean();
    /**
     * What the stream holds of each scope: the cursor the next pass reads it from, empty when it
     * has none, and the time its last full sweep counts from. Every entry holds one of the two.
     */
    private final Map<EntityRef, ScopeCursor> cursors = new LinkedHashMap<>();
    /** The sweeps the first pass goes on with, by scope; empty once it ran. */
    private final Map<EntityRef, Sweep> sweeps = new LinkedHashMap<>();
    private volatile boolean ended;
    private volatile boolean inputCompleted;
    private volatile Thread worker;
    private boolean opened;

    /**
     * A sweep that goes on.
     *
     * @param cursor the connector's cursor of it
     * @param fullSweepAt the time it counts from when it is known to be a full one, else null
     * @param held whether the open held a cursor or a time of the scope beside it
     */
    private record Sweep(String cursor, Timestamp fullSweepAt, boolean held) {
    }

    /**
     * Creates the handler of one call.
     *
     * @param observer takes the frames of the call
     * @param sources the connector's watch of an open, whose {@code since} holds only the entries
     *     with a cursor or a sweep_cursor, the latter as the source sent it; fails with the status of an open it refuses
     * @param errors the status a failure ends the call with
     * @param defaultPoll the wait between passes when the open names none
     * @param clock the time source
     */
    public WatchStream(StreamObserver<WatchChangesResponse> observer, Function<WatchOpen, WatchSource> sources,
            Function<Throwable, StatusRuntimeException> errors, Duration defaultPoll, InstantSource clock) {
        this.observer = observer;
        this.sources = sources;
        this.errors = errors;
        this.defaultPoll = defaultPoll;
        this.clock = clock;
    }

    @Override
    public synchronized void onNext(WatchChangesRequest frame) {
        switch (frame.getFrameCase()) {
            case OPEN -> {
                if (opened) {
                    fail(invalid("open is the first frame and is sent once"));
                    return;
                }
                opened = true;
                worker = Thread.ofVirtual().name("watch-changes").start(() -> run(frame.getOpen()));
            }
            case ACK -> {
                long through = frame.getAck().getThroughSequence();
                if (!opened || through < 0 || through > sequence.get()) {
                    fail(invalid("an ack follows open and names a sequence this stream has sent"));
                    return;
                }
                acked.accumulateAndGet(through, Math::max);
                wakeUp();
            }
            default -> fail(invalid("a frame is an open or an ack"));
        }
    }

    @Override
    public void onError(Throwable failure) {
        ended = true;
        closed.set(true);
        Thread running = worker;
        if (running != null) {
            running.interrupt();
        }
    }

    @Override
    public void onCompleted() {
        inputCompleted = true;
        ended = true;
        if (worker == null) {
            complete();
        }
        wakeUp();
    }

    /** Ends the call with a failure, once. */
    private void fail(Throwable failure) {
        ended = true;
        synchronized (sendLock) {
            if (closed.compareAndSet(false, true)) {
                observer.onError(errors.apply(failure));
            }
        }
        Thread running = worker;
        if (running != null && running != Thread.currentThread()) {
            running.interrupt();
        }
    }

    private void complete() {
        synchronized (sendLock) {
            if (closed.compareAndSet(false, true)) {
                observer.onCompleted();
            }
        }
    }

    private void wakeUp() {
        synchronized (wake) {
            wake.notifyAll();
        }
    }

    private void run(WatchOpen open) {
        try {
            watch(open);
            complete();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (ended) {
                complete();
            } else {
                fail(Status.CANCELLED.withDescription("the watch was interrupted").asRuntimeException());
            }
        } catch (Throwable t) {
            if (ended) {
                complete();
            } else {
                fail(t);
            }
        }
    }

    private void watch(WatchOpen open) throws Exception {
        if (open.getOnExpiredCursor() == ExpiredCursorPolicy.UNRECOGNIZED) {
            throw invalid("on_expired_cursor is a value this connector does not know");
        }
        Duration poll = open.hasPollInterval() ? duration(open.getPollInterval()) : defaultPoll;
        Duration fullInterval = open.hasFullPassInterval() ? duration(open.getFullPassInterval()) : null;
        if (!poll.isPositive() || fullInterval != null && !fullInterval.isPositive()) {
            throw invalid("poll_interval and full_pass_interval must be positive");
        }
        List<ScopeCursor> own;
        try {
            own = SweepCursors.own(open.getSinceList());
        } catch (IllegalArgumentException e) {
            throw invalid("since: " + e.getMessage());
        }
        WatchSource source = sources.apply(open.toBuilder().clearSince().addAllSince(own.stream()
                .filter(entry -> !entry.getCursor().isEmpty() || !entry.getSweepCursor().isEmpty()).toList()).build());
        try {
            watch(open, poll, fullInterval, source);
        } finally {
            source.close();
        }
    }

    private void watch(WatchOpen open, Duration poll, Duration fullInterval, WatchSource source) throws Exception {
        WatchSource.Events events = source.events();
        if (events != null && !events.interval().isPositive()) {
            throw invalid("the interval between reads of the events must be positive");
        }
        for (ScopeCursor cursor : open.getSinceList()) {
            if (cursor.hasFullSweepAt()) {
                try {
                    instant(cursor.getFullSweepAt());
                } catch (DateTimeException e) {
                    throw invalid("since holds a full_sweep_at that is no time");
                }
            }
            boolean held = !cursor.getCursor().isEmpty() || cursor.hasFullSweepAt();
            if (held) {
                cursors.put(cursor.getScope(),
                        cursor.toBuilder().clearSweepCursor().clearSweepBeginPosition().build());
            }
            if (!cursor.getSweepCursor().isEmpty()) {
                SweepCursors.Read sweep = SweepCursors.read(cursor.getSweepCursor());
                sweeps.put(cursor.getScope(), new Sweep(sweep.cursor(), sweep.fullSweepAt(), held));
            }
        }
        WatchSource.Sink sink = new WatchSource.Sink() {
            @Override
            public void send(ExtractEvent event) {
                WatchStream.this.send(event);
            }

            @Override
            public long sequence() {
                return sequence.get();
            }
        };
        try {
            watchLoop(open, poll, fullInterval, source, events, sink);
        } finally {
            acknowledgeOnCompletion(events);
        }
    }

    private void watchLoop(WatchOpen open, Duration poll, Duration fullInterval, WatchSource source,
            WatchSource.Events events, WatchSource.Sink sink) throws Exception {
        Instant nextPass = open.getSkipInitialPass() ? clock.instant().plus(poll) : clock.instant();
        Instant nextDrain = clock.instant();
        boolean atStart = !open.getSkipInitialPass();
        long passes = 0;
        while (!ended) {
            if (events != null) {
                events.acknowledge(acked.get());
            }
            Instant now = clock.instant();
            boolean requested = source.takePassRequest();
            if (requested || !now.isBefore(nextPass)) {
                Map<EntityRef, ScopeCursor> due = fullInterval == null ? Map.of() : takeDue(fullInterval, now);
                WatchSource.Trigger trigger = atStart ? WatchSource.Trigger.START
                        : !due.isEmpty() ? WatchSource.Trigger.FULL_INTERVAL
                        : requested && now.isBefore(nextPass) ? WatchSource.Trigger.REQUESTED
                        : WatchSource.Trigger.TIMER;
                atStart = false;
                pass(source, ++passes, trigger, due, fullInterval, now);
                if (events != null) {
                    events.passed();
                }
                nextPass = clock.instant().plus(poll);
                continue;
            }
            if (events != null && !now.isBefore(nextDrain)) {
                events.drain(sink);
                nextDrain = clock.instant().plus(events.interval());
                continue;
            }
            Instant next = events == null || nextPass.isBefore(nextDrain) ? nextPass : nextDrain;
            long millis = Math.max(1, Math.min(IDLE_CHECK.toMillis(), Duration.between(now, next).toMillis()));
            synchronized (wake) {
                if (!ended && (events == null || !events.acknowledgeable(acked.get()))) {
                    wake.wait(millis);
                }
            }
        }
    }

    private void acknowledgeOnCompletion(WatchSource.Events events) {
        // A final ack can arrive while drain is still recording the frames it sent.
        // Once the client finishes input there is no next loop iteration to apply it.
        if (inputCompleted && !closed.get() && events != null && events.acknowledgeable(acked.get())) {
            try {
                events.acknowledge(acked.get());
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                fail(e);
            }
        }
    }

    /**
     * Takes out the entries of the scopes whose full sweep is due by the
     * interval: those with no time and those with a time the interval ago
     * or longer.
     *
     * @return the entries taken out, by scope
     */
    private Map<EntityRef, ScopeCursor> takeDue(Duration fullInterval, Instant now) {
        Map<EntityRef, ScopeCursor> due = new LinkedHashMap<>();
        cursors.forEach((scope, cursor) -> {
            if (!cursor.hasFullSweepAt() || due(cursor.getFullSweepAt(), fullInterval, now)) {
                due.put(scope, cursor);
            }
        });
        cursors.keySet().removeAll(due.keySet());
        return due;
    }

    private static boolean due(Timestamp fullSweepAt, Duration fullInterval, Instant now) {
        return Duration.between(instant(fullSweepAt), now).compareTo(fullInterval) >= 0;
    }

    /**
     * Runs one pass from the cursors of the entries the stream holds, which
     * are those of the scopes that are not due, and, the first time, from the
     * sweeps that go on, and sends its frames. The marker and the progress of
     * a scope the stream holds no entry for are sent with the pass's
     * {@code full_sweep_at}, those of a full sweep that goes on with the time
     * it began with, and so is a marker with {@code reswept}; any other is
     * sent with none. Then merges into the entries what the pass's markers
     * and its end carry: the cursor of a marker, the pass's time for a
     * marker sent with one, beside the cursor the scope had when its marker
     * carries none, and the cursors of the {@code pass_completed}, where an
     * empty one takes the scope's entry out.
     *
     * @param due the entries taken out before the pass, by scope
     * @param started when the pass starts
     */
    private void pass(WatchSource source, long number, WatchSource.Trigger trigger, Map<EntityRef, ScopeCursor> due,
            Duration fullInterval, Instant started) throws Exception {
        Map<EntityRef, Sweep> goingOn = Map.copyOf(sweeps);
        sweeps.clear();
        Timestamp sweepAt = Stream.concat(
                cursors.values().stream().filter(ScopeCursor::hasFullSweepAt).map(ScopeCursor::getFullSweepAt),
                goingOn.values().stream().map(Sweep::fullSweepAt).filter(Objects::nonNull)
                        .filter(at -> fullInterval == null || !due(at, fullInterval, started)))
                .min(Comparator.comparing(WatchStream::instant)).orElse(timestamp(started));
        Set<EntityRef> notDue = Set.copyOf(cursors.keySet());
        Map<EntityRef, String> finished = new ConcurrentHashMap<>();
        Map<EntityRef, Timestamp> swept = new ConcurrentHashMap<>();
        PassCompleted completed = source.pass(since(goingOn), trigger, event -> {
            if (event.hasScopeProgress()) {
                ScopeProgress progress = event.getScopeProgress();
                Sweep sweep = goingOn.get(progress.getScope());
                Timestamp at = sweep != null ? sweep.fullSweepAt()
                        : notDue.contains(progress.getScope()) ? null : sweepAt;
                send(at == null ? event : event.toBuilder().setScopeProgress(progress.toBuilder()
                        .setCursor(SweepCursors.dated(progress.getCursor(), at))).build());
                return;
            }
            if (!event.hasScopeCompleted()) {
                send(event);
                return;
            }
            ScopeCompleted.Builder marker = event.getScopeCompleted().toBuilder().clearFullSweepAt();
            EntityRef scope = marker.getScope();
            Timestamp at = fullSweepAt(marker, goingOn.get(scope), notDue.contains(scope), sweepAt);
            if (at != null) {
                marker.setFullSweepAt(at);
            }
            send(event.toBuilder().setScopeCompleted(marker).build());
            if (at != null) {
                swept.put(scope, at);
            }
            finished.merge(scope, marker.getCursor(), (before, now) -> now.isEmpty() ? before : now);
        }, () -> ended).toBuilder().setPass(number).build();
        finished.forEach((scope, cursor) -> {
            if (swept.containsKey(scope)) {
                merge(scope, cursor.isEmpty() && due.containsKey(scope) ? due.get(scope).getCursor() : cursor,
                        swept.get(scope));
            } else if (!cursor.isEmpty()) {
                merge(scope, cursor, null);
            }
        });
        for (ScopeCursor cursor : completed.getCursorsList()) {
            merge(cursor.getScope(), cursor.getCursor(), null);
        }
        send(ExtractEvent.newBuilder().setPassCompleted(completed).build());
    }

    /**
     * What the source is given for a pass: the entries with a cursor, and of
     * each scope whose sweep goes on the sweep's cursor, beside the scope's
     * cursor unless the sweep is a full one.
     */
    private List<ScopeCursor> since(Map<EntityRef, Sweep> goingOn) {
        Map<EntityRef, ScopeCursor> since = new LinkedHashMap<>();
        cursors.forEach((scope, entry) -> {
            if (!entry.getCursor().isEmpty()) {
                since.put(scope, entry);
            }
        });
        goingOn.forEach((scope, sweep) -> {
            ScopeCursor.Builder entry = sweep.fullSweepAt() == null && since.containsKey(scope)
                    ? since.get(scope).toBuilder() : ScopeCursor.newBuilder();
            if (!scope.equals(EntityRef.getDefaultInstance())) {
                entry.setScope(scope);
            }
            since.put(scope, entry.setSweepCursor(sweep.cursor()).build());
        });
        return List.copyOf(since.values());
    }

    /**
     * The time a marker is sent with: of a full sweep that went on, the time
     * it began with; of one that went on with nothing else held of its scope,
     * the pass's or the marker's {@code started_at} when that is earlier;
     * null for a marker sent with none.
     */
    private static Timestamp fullSweepAt(ScopeCompletedOrBuilder marker, Sweep sweep, boolean notDue,
            Timestamp sweepAt) {
        if (sweep != null && sweep.fullSweepAt() != null) {
            return sweep.fullSweepAt();
        }
        if (sweep != null && !sweep.held()) {
            return marker.hasStartedAt() && instant(marker.getStartedAt()).isBefore(instant(sweepAt))
                    ? marker.getStartedAt() : sweepAt;
        }
        return marker.getReswept() || sweep == null && !notDue ? sweepAt : null;
    }

    /**
     * Merges a cursor and a time into the entry of a scope: an empty cursor
     * and a null time keep what the entry holds, and both together take the
     * entry out.
     */
    private void merge(EntityRef scope, String cursor, Timestamp sweepAt) {
        if (cursor.isEmpty() && sweepAt == null) {
            cursors.remove(scope);
            return;
        }
        ScopeCursor held = cursors.get(scope);
        ScopeCursor.Builder merged = held != null ? held.toBuilder() : ScopeCursor.newBuilder();
        if (held == null && !scope.equals(EntityRef.getDefaultInstance())) {
            merged.setScope(scope);
        }
        if (!cursor.isEmpty()) {
            merged.setCursor(cursor);
        }
        if (sweepAt != null) {
            merged.setFullSweepAt(sweepAt);
        }
        cursors.put(scope, merged.build());
    }

    /** Sends one frame under the next sequence. */
    private void send(ExtractEvent event) {
        synchronized (sendLock) {
            if (ended || closed.get()) {
                throw Status.CANCELLED.withDescription("the watch has ended").asRuntimeException();
            }
            observer.onNext(WatchChangesResponse.newBuilder().setEvent(event)
                    .setSequence(sequence.incrementAndGet()).build());
        }
    }

    private static StatusRuntimeException invalid(String message) {
        return Status.INVALID_ARGUMENT.withDescription(message).asRuntimeException();
    }

    private static Duration duration(com.google.protobuf.Duration value) {
        return Duration.ofSeconds(value.getSeconds(), value.getNanos());
    }

    private static Instant instant(Timestamp value) {
        return Instant.ofEpochSecond(value.getSeconds(), value.getNanos());
    }

    private static Timestamp timestamp(Instant value) {
        return Timestamp.newBuilder().setSeconds(value.getEpochSecond()).setNanos(value.getNano()).build();
    }
}
