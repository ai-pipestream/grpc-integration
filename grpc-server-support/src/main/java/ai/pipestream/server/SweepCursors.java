package ai.pipestream.server;

import ai.pipestream.integration.v1.ScopeCursor;
import com.google.protobuf.Timestamp;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.List;

/**
 * The {@code ScopeCursor.sweep_cursor} of a sweep a {@link WatchStream} ran:
 * the connector's own cursor and, when the sweep is a full one, the time it
 * counts from in front of it. A connector reads the entries it is sent
 * through {@link #own}, whichever stream stored them.
 */
public final class SweepCursors {

    private static final String FULL_SWEEP_AT = "full_sweep_at=";
    private static final char END = ';';

    private SweepCursors() {
    }

    /**
     * Gives entries their sweep cursors as the connector sent them.
     *
     * @param since the entries of an Extract request or a WatchChanges open
     * @return the entries, in order, each {@code sweep_cursor} without the time a watch stream put in front of it
     * @throws IllegalArgumentException when a time in front of a cursor is no time
     */
    public static List<ScopeCursor> own(List<ScopeCursor> since) {
        return since.stream().map(entry -> entry.getSweepCursor().isEmpty() ? entry
                : entry.toBuilder().setSweepCursor(read(entry.getSweepCursor()).cursor()).build()).toList();
    }

    /**
     * A sweep cursor taken apart.
     *
     * @param cursor the connector's cursor
     * @param fullSweepAt the time the full sweep counts from; null when none is in front of the cursor
     */
    record Read(String cursor, Timestamp fullSweepAt) {
    }

    /** Takes a sweep cursor apart. */
    static Read read(String sweepCursor) {
        int end = sweepCursor.indexOf(END);
        if (end < 0 || !sweepCursor.startsWith(FULL_SWEEP_AT)) {
            return new Read(sweepCursor, null);
        }
        try {
            Instant at = Instant.parse(sweepCursor.substring(FULL_SWEEP_AT.length(), end));
            return new Read(sweepCursor.substring(end + 1),
                    Timestamp.newBuilder().setSeconds(at.getEpochSecond()).setNanos(at.getNano()).build());
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("a sweep_cursor holds a full_sweep_at that is no time", e);
        }
    }

    /** Puts the time a full sweep counts from in front of the connector's cursor; an empty cursor stays empty. */
    static String dated(String cursor, Timestamp fullSweepAt) {
        return cursor.isEmpty() ? cursor : FULL_SWEEP_AT
                + Instant.ofEpochSecond(fullSweepAt.getSeconds(), fullSweepAt.getNanos()) + END + cursor;
    }
}
