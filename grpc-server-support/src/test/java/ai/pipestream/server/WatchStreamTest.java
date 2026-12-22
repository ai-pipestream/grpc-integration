package ai.pipestream.server;

import static org.assertj.core.api.Assertions.assertThat;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchAck;
import ai.pipestream.integration.v1.WatchChangesRequest;
import ai.pipestream.integration.v1.WatchChangesResponse;
import ai.pipestream.integration.v1.WatchOpen;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/** The passes, sequences, acks and framing of {@link WatchStream}. */
class WatchStreamTest {

    private static final EntityRef SCOPE = EntityRef.newBuilder().setKind("space").setNativeId("S").build();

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
            return PassCompleted.newBuilder().setFull(from.isEmpty()).addCursors(ScopeCursor.newBuilder()
                    .setScope(SCOPE).setCursor("c" + since.size())).build();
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
        source.markers = List.of(ScopeCompleted.newBuilder().setScope(SCOPE).setCursor("replaced").build(),
                ScopeCompleted.newBuilder().setScope(other).setCursor("t1").build(),
                ScopeCompleted.newBuilder().setScope(SCOPE.toBuilder().setNativeId("U")).build(),
                ScopeCompleted.newBuilder().setCursor("w1").build());
        WatchStream stream = stream(frames, source);

        stream.onNext(open(polling(20)));
        await(() -> frames.passes().size() >= 2);
        stream.onCompleted();

        assertThat(frames.ended.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(source.since.get(1)).containsExactlyInAnyOrder(
                ScopeCursor.newBuilder().setScope(SCOPE).setCursor("c1").build(),
                ScopeCursor.newBuilder().setScope(other).setCursor("t1").build(),
                ScopeCursor.newBuilder().setCursor("w1").build());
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
