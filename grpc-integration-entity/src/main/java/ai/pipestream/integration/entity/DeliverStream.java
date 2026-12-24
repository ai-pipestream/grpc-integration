package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.DeliverRequest;
import ai.pipestream.integration.v1.DeliverResponse;
import ai.pipestream.integration.v1.SinkServiceGrpc;
import io.grpc.Channel;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * One Deliver stream to a sink, with the deliveries sent on it that the sink
 * has not answered yet. Used by one thread.
 *
 * @param <T> what the caller keeps of a delivery until its answer
 */
final class DeliverStream<T> implements AutoCloseable {

    /**
     * A delivery the sink has not answered.
     *
     * @param <T> what the caller keeps of it
     * @param request the delivery as sent
     * @param kept what the caller keeps of it
     * @param deadline the {@link System#nanoTime} its answer is due by
     */
    record Sent<T>(DeliverRequest request, T kept, long deadline) {
    }

    /**
     * An answered delivery.
     *
     * @param <T> what the caller kept of it
     * @param delivery what the caller kept of it
     * @param response the sink's answer
     */
    record Answered<T>(T delivery, DeliverResponse response) {
    }

    private final Context.CancellableContext call;
    private final Duration timeout;
    private final BooleanSupplier closed;
    private final BlockingQueue<Object> answers = new LinkedBlockingQueue<>();
    private final Map<String, Sent<T>> inFlight = new LinkedHashMap<>();
    private final StreamObserver<DeliverRequest> requests;
    private long deliveries;
    private boolean answered;
    private boolean broken;

    /**
     * Opens the stream.
     *
     * @param sink a channel to the sink
     * @param call the context the stream runs in; cancelled with the stream
     * @param timeout how long the sink may take to answer a delivery
     * @param closed tells that the caller stops and waits for no answer
     */
    DeliverStream(Channel sink, Context.CancellableContext call, Duration timeout, BooleanSupplier closed) {
        this.call = call;
        this.timeout = timeout;
        this.closed = closed;
        Context previous = call.attach();
        try {
            requests = SinkServiceGrpc.newStub(sink).deliver(new StreamObserver<DeliverResponse>() {
                @Override
                public void onNext(DeliverResponse answer) {
                    answers.add(answer);
                }

                @Override
                public void onError(Throwable failure) {
                    answers.add(failure);
                }

                @Override
                public void onCompleted() {
                    answers.add(Status.INTERNAL.withDescription("the sink ended the Deliver stream")
                            .asRuntimeException());
                }
            });
        } finally {
            call.detach(previous);
        }
    }

    /**
     * The id of the next delivery.
     *
     * @return an id no other delivery of the stream has
     */
    String nextId() {
        return Long.toString(++deliveries);
    }

    /**
     * Sends a delivery without waiting for its answer.
     *
     * @param request the delivery, with an id of {@link #nextId}
     * @param kept what to give back with its answer
     */
    void send(DeliverRequest request, T kept) {
        inFlight.put(request.getDeliveryId(), new Sent<>(request, kept, System.nanoTime() + timeout.toNanos()));
        requests.onNext(request);
    }

    /**
     * How many deliveries the sink has not answered.
     *
     * @return their number
     */
    int size() {
        return inFlight.size();
    }

    /**
     * The deliveries the sink has not answered.
     *
     * @return them, oldest first
     */
    List<Sent<T>> unanswered() {
        return new ArrayList<>(inFlight.values());
    }

    /**
     * True when an answer or the end of the stream is there to be read.
     *
     * @return whether {@link #next} returns or throws at once
     */
    boolean ready() {
        return !answers.isEmpty();
    }

    /**
     * True once the sink has answered a delivery.
     *
     * @return whether it has
     */
    boolean answered() {
        return answered;
    }

    /**
     * True when the stream carries no more deliveries.
     *
     * @return whether it failed, ended or was cancelled
     */
    boolean broken() {
        return broken;
    }

    /**
     * Waits for the next answer, to whichever delivery it is.
     *
     * @return the answered delivery, which is in flight no more
     * @throws LedgerWorkers.Overdue when the sink does not answer the oldest delivery within the timeout; the
     *     stream is cancelled
     * @throws StatusRuntimeException when the stream fails, or answers a delivery that is not in flight
     */
    Answered<T> next() {
        Sent<T> oldest = inFlight.values().iterator().next();
        Object answer = answers.poll();
        try {
            while (answer == null) {
                long left = oldest.deadline() - System.nanoTime();
                if (left <= 0) {
                    cancel();
                    throw new LedgerWorkers.Overdue("the sink did not answer delivery "
                            + oldest.request().getDeliveryId() + " of binding " + oldest.request().getBindingId()
                            + " within " + timeout, null);
                }
                answer = answers.poll(Math.min(left, TimeUnit.SECONDS.toNanos(1)), TimeUnit.NANOSECONDS);
                if (closed.getAsBoolean()) {
                    cancel();
                    throw Status.CANCELLED.withDescription("deliveries stopped").asRuntimeException();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            cancel();
            throw Status.CANCELLED.withDescription("interrupted").asRuntimeException();
        }
        if (answer instanceof Throwable failure) {
            broken = true;
            throw Status.fromThrowable(failure).asRuntimeException(Status.trailersFromThrowable(failure));
        }
        DeliverResponse response = (DeliverResponse) answer;
        Sent<T> delivery = inFlight.remove(response.getDeliveryId());
        if (delivery == null) {
            cancel();
            throw Status.INTERNAL.withDescription("the sink answered delivery " + response.getDeliveryId()
                    + ", which was not in flight").asRuntimeException();
        }
        answered = true;
        return new Answered<>(delivery.kept(), response);
    }

    private void cancel() {
        broken = true;
        call.cancel(null);
    }

    /** Ends the stream; a delivery still in flight is given up. */
    @Override
    public void close() {
        if (!broken) {
            requests.onCompleted();
        }
        call.cancel(null);
    }
}
