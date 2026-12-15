package ai.pipestream.server;

import io.grpc.Status;

import java.io.Serial;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.UnaryOperator;

/**
 * The answers of the writes that ran under an idempotency key, kept in
 * memory: a second write of a connection with the same key is answered with
 * the first one's answer and not run again. A failed write keeps no record.
 *
 * @param <T> what a write answers: a receipt, or the frames of an action
 */
public final class WriteDedupe<T> {

    /** The keys kept before the oldest is dropped. */
    public static final int DEFAULT_CAPACITY = 10_000;

    /**
     * A write that runs once.
     *
     * @param <T> what the write answers
     */
    @FunctionalInterface
    public interface Write<T> {
        /**
         * Makes the write.
         *
         * @return its answer
         * @throws Exception when the write fails
         */
        T run() throws Exception;
    }

    private record Key(String connectionId, String idempotencyKey) {
    }

    private record Entry<T>(String digest, CompletableFuture<T> receipt) {
    }

    private final Map<Key, Entry<T>> entries;
    private final UnaryOperator<T> replayed;

    /**
     * Creates the record.
     *
     * @param capacity the keys kept before the oldest is dropped
     * @param replayed marks an answer as the one of an earlier write
     */
    public WriteDedupe(int capacity, UnaryOperator<T> replayed) {
        this.replayed = replayed;
        this.entries = new LinkedHashMap<>() {
            @Serial
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<Key, Entry<T>> eldest) {
                return size() > capacity;
            }
        };
    }

    /**
     * Runs a write unless one with its key already ran or is running.
     *
     * @param connectionId the connection the write names
     * @param idempotencyKey the caller's key
     * @param digest what the write asks for; a key is bound to the first digest it ran with
     * @param write the write
     * @return the answer; marked as replayed when it is the answer of an earlier write
     * @throws Exception when the write fails, or {@link WriteRefused}
     *         when the key was used for another write
     */
    public T run(String connectionId, String idempotencyKey, String digest, Write<T> write) throws Exception {
        Key key = new Key(connectionId, idempotencyKey);
        while (true) {
            Entry<T> mine = new Entry<>(digest, new CompletableFuture<>());
            Entry<T> first;
            synchronized (entries) {
                first = entries.putIfAbsent(key, mine);
            }
            if (first == null) {
                try {
                    T receipt = write.run();
                    mine.receipt().complete(receipt);
                    return receipt;
                } catch (Throwable t) {
                    synchronized (entries) {
                        entries.remove(key, mine);
                    }
                    mine.receipt().completeExceptionally(t);
                    throw t;
                }
            }
            if (!first.digest().equals(digest)) {
                throw new WriteRefused(Status.Code.INVALID_ARGUMENT, "", "idempotency_key "
                        + idempotencyKey + " was used for another write of this connection");
            }
            try {
                return replayed.apply(first.receipt().get());
            } catch (ExecutionException e) {
                // The write that held the key failed and left no record: this one runs.
            }
        }
    }
}
