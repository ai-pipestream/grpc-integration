package ai.pipestream.server;

import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import java.time.Duration;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * What one connector watches for one {@code WatchChanges} call: its passes
 * and, between them, the upstream events of the connection.
 */
public interface WatchSource {

    /** Why a pass ran. */
    enum Trigger {
        /** The first pass of the stream. */
        START,
        /** The poll interval passed. */
        TIMER,
        /** A scope's full sweep is due by the full pass interval, so the pass is given nothing for the scope. */
        FULL_INTERVAL,
        /** An upstream event asked for a pass before the poll interval passed. */
        REQUESTED
    }

    /**
     * Runs one pass. The next pass of the stream starts from the cursors its
     * scope markers and its {@code pass_completed} carry, without those of
     * the scopes whose full sweep is due by then. An empty cursor in the
     * {@code pass_completed} starts its scope over: the next pass is given
     * nothing for it and its marker is dated again.
     *
     * @param since the entries to start from, each with a cursor, a sweep_cursor or both. A scope with a
     *     sweep_cursor, which only the first pass of a stream is given, goes on with the sweep the
     *     cursor was sent in, or starts it over: from the entry's cursor, or in full when it holds
     *     none. A scope with no entry is swept in full
     * @param trigger why the pass runs
     * @param send takes every event of the pass but its {@code pass_completed}; the stream sets
     *     {@code full_sweep_at} on the marker of a scope whose full sweep was due and on one with
     *     {@code reswept}, and clears it on any other, which may be one of a scope that has no cursor.
     *     A {@code scope_progress} covers the events before it
     * @param ended true once the stream has ended and the pass should stop
     * @return the pass's {@code pass_completed}; the stream numbers and sends it
     * @throws Exception when the pass fails, which ends the stream
     */
    PassCompleted pass(List<ScopeCursor> since, Trigger trigger, Consumer<ExtractEvent> send, BooleanSupplier ended)
            throws Exception;

    /**
     * Takes a request for a pass that an upstream event made since the last
     * call; the stream asks at least once a second and runs the pass at once.
     *
     * @return true when a pass was requested
     */
    default boolean takePassRequest() {
        return false;
    }

    /** Releases what the source holds; called once when the stream ends. */
    default void close() {
    }

    /**
     * The upstream events of the connection between passes.
     *
     * @return the events; null when the connection has none
     */
    default Events events() {
        return null;
    }

    /** Upstream events a connector reads between passes and acknowledges upstream once the caller has. */
    interface Events {

        /**
         * The wait between two reads of the events.
         *
         * @return a positive duration
         */
        Duration interval();

        /**
         * Reads the waiting events and sends what they resolve to.
         *
         * @param sink sends frames and tells the sequence of the last one sent
         * @throws Exception when the read fails in a way that ends the stream
         */
        void drain(Sink sink) throws Exception;

        /**
         * Acknowledges upstream the events whose frames the caller has acknowledged.
         *
         * @param through the last sequence the caller acknowledged
         * @throws Exception when the acknowledgement fails in a way that ends the stream
         */
        void acknowledge(long through) throws Exception;

        /**
         * Whether an event waits only for an acknowledgement the caller has sent.
         *
         * @param through the last sequence the caller acknowledged
         * @return true when {@link #acknowledge} has work
         */
        boolean acknowledgeable(long through);

        /**
         * Called after each pass.
         *
         * @throws Exception when what follows a pass fails in a way that ends the stream
         */
        default void passed() throws Exception {
        }
    }

    /** Sends the frames of the events. */
    interface Sink {

        /**
         * Sends one frame under the next sequence.
         *
         * @param event the frame
         * @throws io.grpc.StatusRuntimeException CANCELLED once the stream has ended
         */
        void send(ExtractEvent event);

        /**
         * The sequence of the last frame sent.
         *
         * @return 0 before the first frame
         */
        long sequence();
    }
}
