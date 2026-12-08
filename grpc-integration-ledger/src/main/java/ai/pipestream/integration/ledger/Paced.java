package ai.pipestream.integration.ledger;

import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;

import java.util.Iterator;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

/** Sends a prepared list of messages on a server stream as the client takes them. */
final class Paced<T> {

    private final ServerCallStreamObserver<T> call;
    private final Iterator<T> rest;
    private final ReentrantLock lock = new ReentrantLock();
    private boolean completed;

    private Paced(ServerCallStreamObserver<T> call, List<T> messages) {
        this.call = call;
        this.rest = messages.iterator();
    }

    /**
     * Sends every message, then completes the call. A cancelled call is left as it is.
     *
     * @param observer the server side of a server-streaming call
     * @param messages what to send, in order
     * @param <T> the response type
     */
    static <T> void send(StreamObserver<T> observer, List<T> messages) {
        ServerCallStreamObserver<T> call = (ServerCallStreamObserver<T>) observer;
        Paced<T> paced = new Paced<>(call, messages);
        call.setOnCancelHandler(() -> { });
        call.setOnReadyHandler(paced::drain);
        paced.drain();
    }

    private void drain() {
        lock.lock();
        try {
            while (rest.hasNext() && call.isReady()) {
                call.onNext(rest.next());
            }
            if (!rest.hasNext() && !completed && !call.isCancelled()) {
                completed = true;
                call.onCompleted();
            }
        } finally {
            lock.unlock();
        }
    }
}
