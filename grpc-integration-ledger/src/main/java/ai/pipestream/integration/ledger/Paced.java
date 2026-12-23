package ai.pipestream.integration.ledger;

import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.ArrayDeque;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/** Sends the messages a call produces on its server stream as the client takes them. */
final class Paced<T> {

    private final ServerCallStreamObserver<T> call;
    private final ArrayDeque<T> held = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock();
    private boolean produced;
    private Throwable failure;
    private boolean ended;

    private Paced(ServerCallStreamObserver<T> call) {
        this.call = call;
    }

    /**
     * Runs a call and sends every message it produces, then completes the
     * stream, or ends it with what the call threw. A cancelled stream is left
     * as it is, and the call runs to its end.
     *
     * @param observer the server side of a server-streaming call
     * @param work produces the messages, in order
     * @param <T> the response type
     */
    static <T> void send(StreamObserver<T> observer, Consumer<Consumer<T>> work) {
        ServerCallStreamObserver<T> call = (ServerCallStreamObserver<T>) observer;
        Paced<T> paced = new Paced<>(call);
        call.setOnCancelHandler(() -> { });
        call.setOnReadyHandler(paced::drain);
        Throwable failure = null;
        try {
            work.accept(paced::add);
        } catch (Throwable t) {
            failure = t;
        }
        paced.end(failure);
    }

    private void add(T message) {
        lock.lock();
        try {
            held.add(message);
        } finally {
            lock.unlock();
        }
        drain();
    }

    private void end(Throwable thrown) {
        lock.lock();
        try {
            produced = true;
            failure = thrown;
        } finally {
            lock.unlock();
        }
        drain();
    }

    private void drain() {
        lock.lock();
        try {
            while (!held.isEmpty() && call.isReady()) {
                call.onNext(held.remove());
            }
            if (held.isEmpty() && produced && !ended && !call.isCancelled()) {
                ended = true;
                if (failure == null) {
                    call.onCompleted();
                } else {
                    LedgerErrors.fail(call, failure);
                }
            }
        } finally {
            lock.unlock();
        }
    }
}
