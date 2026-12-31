package ai.pipestream.integration.entity;

import java.time.Duration;
import java.time.InstantSource;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Removes from the run store what is older than the retention time, again
 * and again until closed: ended runs, and the old frames and passes of the
 * runs that go on ({@link RunStore#removeBefore}). Nothing a run resumes
 * from is among them: that is the checkpoint of the ledger and the scopes
 * kept with the run.
 */
final class RunRetention implements AutoCloseable {

    /** Longest time between two rounds. */
    static final Duration LONGEST_WAIT = Duration.ofHours(1);

    private static final System.Logger LOG = System.getLogger(RunRetention.class.getName());
    private static final Duration SHORTEST_WAIT = Duration.ofSeconds(1);
    private static final int WAITS_PER_RETENTION = 10;
    private static final int REMOVED_AT_ONCE = 1000;
    /** Pause between two removals, in which the runs write to the store. */
    private static final Duration BREATH = Duration.ofMillis(10);

    private final RunStore store;
    private final Duration retention;
    private final InstantSource clock;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    /**
     * Creates the worker; nothing is removed until {@link #start}.
     *
     * @param store where the runs are kept
     * @param retention how long an ended run, a frame and a pass are kept
     * @param clock tells the time
     */
    RunRetention(RunStore store, Duration retention, InstantSource clock) {
        if (!retention.isPositive()) {
            throw new IllegalArgumentException("runs must be kept for longer than no time");
        }
        this.store = store;
        this.retention = retention;
        this.clock = clock;
    }

    /** Removes what is too old now and from then on. */
    void start() {
        executor.execute(this::loop);
    }

    private void loop() {
        try {
            while (true) {
                try {
                    round();
                } catch (RuntimeException e) {
                    LOG.log(System.Logger.Level.WARNING, "removing old runs failed; it is tried again", e);
                }
                Thread.sleep(pause(retention));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * How long after one round the next begins.
     *
     * @param retention the retention time
     * @return a tenth of it, at least a second and at most {@link #LONGEST_WAIT}
     */
    static Duration pause(Duration retention) {
        Duration part = retention.dividedBy(WAITS_PER_RETENTION);
        return part.compareTo(SHORTEST_WAIT) < 0 ? SHORTEST_WAIT
                : part.compareTo(LONGEST_WAIT) > 0 ? LONGEST_WAIT : part;
    }

    /**
     * Removes all that is too old now.
     *
     * @throws InterruptedException when interrupted between two removals
     */
    void round() throws InterruptedException {
        while (store.removeBefore(clock.instant().minus(retention), REMOVED_AT_ONCE)) {
            Thread.sleep(BREATH);
        }
    }

    /** Stops removing. */
    @Override
    public void close() {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                LOG.log(System.Logger.Level.WARNING, "the removal of old runs did not stop in 10 seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
