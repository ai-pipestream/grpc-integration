package ai.pipestream.integration.sinks;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * When the bundles with unwritten changes are written. A bundle is due once
 * its changes have been quiet, or have kept coming too long. One whose
 * archives alone were left behind is due when they may be written. One that
 * failed is due after a wait that doubles with every failure in a row, up to
 * a ceiling, whatever changes come meanwhile. A bundle is handed out to one
 * writer at a time.
 */
final class BundleSchedule {

    /**
     * A binding's times.
     *
     * @param quiet how long a bundle's changes are quiet before it is written
     * @param maxDelay the longest a change waits while others keep coming
     * @param firstRetry the wait after a first failure
     * @param maxRetry the longest wait after a failure
     * @param archiveInterval the shortest time between two writes of a bundle's archives, zero when there is none
     */
    record Timing(Duration quiet, Duration maxDelay, Duration firstRetry, Duration maxRetry,
            Duration archiveInterval) {
    }

    /** A bundle that has unwritten changes, waits for its archives or is being written. */
    private static final class Waiting {
        private OkfBinding binding;
        private Timing timing;
        /** The first and last change no writer has been handed; null when there is none. */
        private Instant first;
        private Instant last;
        /** When the archives the last write left behind may be written; null when it left none. */
        private Instant archivesAt;
        private boolean writing;
        /** The last wait after a failure, and when it ends; null unless the last try failed. */
        private Duration wait;
        private Instant retryAt;

        private boolean due(Instant now) {
            if (writing) {
                return false;
            }
            if (retryAt != null) {
                return !now.isBefore(retryAt);
            }
            if (first == null) {
                return !now.isBefore(archivesAt);
            }
            return !now.isBefore(last.plus(timing.quiet())) || !now.isBefore(first.plus(timing.maxDelay()));
        }
    }

    private final Map<OkfBundleId, Waiting> bundles = new HashMap<>();

    /**
     * Notes a change of a bundle. A change that comes with other settings or
     * secrets than the last ends the wait after a failure.
     *
     * @param bundle the bundle
     * @param binding the binding the change was delivered with
     * @param timing the binding's times
     * @param now the time of the change
     */
    synchronized void changed(OkfBundleId bundle, OkfBinding binding, Timing timing, Instant now) {
        Waiting waiting = bundles.computeIfAbsent(bundle, id -> new Waiting());
        if (!binding.equals(waiting.binding)) {
            waiting.wait = null;
            waiting.retryAt = null;
        }
        waiting.binding = binding;
        waiting.timing = timing;
        if (waiting.first == null) {
            waiting.first = now;
        }
        waiting.last = now;
    }

    /**
     * Notes a bundle found with unwritten changes; it is due at once.
     *
     * @param bundle the bundle
     * @param binding its binding
     * @param timing the binding's times
     * @param now the time it was found
     */
    synchronized void found(OkfBundleId bundle, OkfBinding binding, Timing timing, Instant now) {
        changed(bundle, binding, timing, now);
        bundles.get(bundle).retryAt = now;
    }

    /**
     * Hands out the bundles that are due; each must be answered with {@link #written} or {@link #failed}.
     *
     * @param now the time
     * @return the bundles to write
     */
    synchronized List<OkfBundleId> take(Instant now) {
        List<OkfBundleId> due = new ArrayList<>();
        bundles.forEach((bundle, waiting) -> {
            if (waiting.due(now)) {
                waiting.writing = true;
                waiting.first = null;
                waiting.last = null;
                waiting.archivesAt = null;
                due.add(bundle);
            }
        });
        return due;
    }

    /**
     * Notes that a bundle handed out was written.
     *
     * @param bundle the bundle
     * @param archivesAt when its archives may be written, or {@code null} when they were not left behind
     */
    synchronized void written(OkfBundleId bundle, Instant archivesAt) {
        Waiting waiting = bundles.get(bundle);
        waiting.writing = false;
        waiting.wait = null;
        waiting.retryAt = null;
        waiting.archivesAt = archivesAt;
        if (waiting.first == null && archivesAt == null) {
            bundles.remove(bundle);
        }
    }

    /**
     * Notes that a bundle handed out was not written.
     *
     * @param bundle the bundle
     * @param now the time it failed
     * @return how long until it is due again
     */
    synchronized Duration failed(OkfBundleId bundle, Instant now) {
        Waiting waiting = bundles.get(bundle);
        waiting.writing = false;
        if (waiting.first == null) {
            waiting.first = now;
            waiting.last = now;
        }
        Duration longest = waiting.timing.maxRetry();
        if (waiting.wait == null) {
            waiting.wait = waiting.timing.firstRetry();
        } else if (waiting.wait.compareTo(longest.dividedBy(2)) >= 0) {
            waiting.wait = longest;
        } else {
            waiting.wait = waiting.wait.multipliedBy(2);
        }
        waiting.retryAt = now.plus(waiting.wait);
        return waiting.wait;
    }
}
