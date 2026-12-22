package ai.pipestream.server;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExpiredCursorPolicy;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * One {@code ConnectorService.WatchChanges} call: a pass at start (unless the
 * open skips it), each poll interval and when the source asks for one
 * ({@link WatchSource#takePassRequest()}), a full pass each full pass
 * interval, and between passes the upstream events of the connector's
 * {@link WatchSource}. Frames carry increasing sequences; the caller's acks
 * let the source acknowledge its events upstream.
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
    /** The cursors the next pass starts from, by scope. */
    private final Map<EntityRef, ScopeCursor> cursors = new LinkedHashMap<>();
    private volatile boolean ended;
    private volatile boolean inputCompleted;
    private volatile Thread worker;
    private boolean opened;

    /**
     * Creates the handler of one call.
     *
     * @param observer takes the frames of the call
     * @param sources the connector's watch of an open; fails with the status of an open it refuses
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
        WatchSource source = sources.apply(open);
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
            cursors.put(cursor.getScope(), cursor);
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
        Instant lastFull = open.hasLastFullPassAt() ? Instant.ofEpochSecond(open.getLastFullPassAt().getSeconds(),
                open.getLastFullPassAt().getNanos()) : null;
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
                boolean fullDue = fullInterval != null
                        && (lastFull == null || !now.isBefore(lastFull.plus(fullInterval)));
                boolean full = cursors.isEmpty() || fullDue;
                WatchSource.Trigger trigger = atStart ? WatchSource.Trigger.START
                        : fullDue ? WatchSource.Trigger.FULL_INTERVAL
                        : requested && now.isBefore(nextPass) ? WatchSource.Trigger.REQUESTED
                        : WatchSource.Trigger.TIMER;
                atStart = false;
                PassCompleted completed = pass(source, full ? List.of() : List.copyOf(cursors.values()), ++passes,
                        trigger);
                if (completed.getFull()) {
                    lastFull = Instant.ofEpochSecond(completed.getCompletedAt().getSeconds(),
                            completed.getCompletedAt().getNanos());
                }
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

    /** Runs one pass, sends its frames and keeps the cursors of its markers and its end for the next. */
    private PassCompleted pass(WatchSource source, List<ScopeCursor> since, long number, WatchSource.Trigger trigger)
            throws Exception {
        Map<EntityRef, ScopeCursor> finished = new ConcurrentHashMap<>();
        PassCompleted completed = source.pass(since, trigger, event -> {
            send(event);
            ScopeCompleted marker = event.getScopeCompleted();
            if (!marker.getCursor().isEmpty()) {
                ScopeCursor.Builder cursor = ScopeCursor.newBuilder().setCursor(marker.getCursor());
                if (marker.hasScope()) {
                    cursor.setScope(marker.getScope());
                }
                finished.put(marker.getScope(), cursor.build());
            }
        }, () -> ended).toBuilder().setPass(number).build();
        cursors.putAll(finished);
        for (ScopeCursor cursor : completed.getCursorsList()) {
            cursors.put(cursor.getScope(), cursor);
        }
        send(ExtractEvent.newBuilder().setPassCompleted(completed).build());
        return completed;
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
}
