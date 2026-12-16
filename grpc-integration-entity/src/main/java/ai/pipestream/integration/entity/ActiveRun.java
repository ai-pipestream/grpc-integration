package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Run;
import io.grpc.Context;
import java.util.concurrent.Future;
import java.util.function.Consumer;

/** A run this process is running: its state so far and what stops it. */
final class ActiveRun {

    private final Run.Builder run;
    /** Cancelled to stop the run's connector calls. */
    final Context.CancellableContext context = Context.ROOT.withCancellation();
    /** Set by CancelRun before the context is cancelled. */
    volatile boolean cancelled;
    /** Set before the run's terminal frame is logged; an ended run no longer holds its scope. */
    volatile boolean ended;
    /** The task running the run. */
    volatile Future<?> future;

    /**
     * Wraps a run.
     *
     * @param run the run as stored
     */
    ActiveRun(Run run) {
        this.run = run.toBuilder();
    }

    /**
     * The run as it stands.
     *
     * @return a copy of the run
     */
    synchronized Run snapshot() {
        return run.build();
    }

    /**
     * Changes the run.
     *
     * @param change applied to the run under its lock
     */
    synchronized void update(Consumer<Run.Builder> change) {
        change.accept(run);
    }

    /**
     * The run id.
     *
     * @return the id
     */
    synchronized String runId() {
        return run.getRunId();
    }
}
