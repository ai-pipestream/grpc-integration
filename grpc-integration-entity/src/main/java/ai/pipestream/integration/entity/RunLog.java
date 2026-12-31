package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * The event logs of the runs: frames are appended to the store and the
 * watchers of a run are woken, so {@code WatchRun} replays a log and then
 * follows it until the run's terminal frame. Past the number of frames a log
 * is told to keep, the oldest are pruned a batch at a time as frames are
 * appended; {@link RunRetention} removes them by age. A watcher that would miss one is refused.
 */
final class RunLog {

    private static final int PAGE = 256;
    private static final long WAIT_MILLIS = 500;
    private static final int MOST_PRUNED_AT_ONCE = 1000;

    private final RunStore store;
    private final int frames;
    private final int pruned;
    private final Object appended = new Object();

    /**
     * Creates the log over a store.
     *
     * @param store where the runs and their frames are kept
     * @param frames the newest frames each log keeps, from 1
     */
    RunLog(RunStore store, int frames) {
        if (frames < 1) {
            throw new IllegalArgumentException("a run's log must keep at least 1 frame");
        }
        this.store = store;
        this.frames = frames;
        this.pruned = Math.clamp(frames / 10, 1, MOST_PRUNED_AT_ONCE);
    }

    /**
     * The store the log writes to.
     *
     * @return the store
     */
    RunStore store() {
        return store;
    }

    /**
     * Appends a frame to a run's log, prunes the log when a batch of its
     * frames is past what it keeps, and wakes its watchers.
     *
     * @param runId the run
     * @param frame the frame; the sequence is assigned
     * @return the frame as logged
     */
    WatchRunResponse append(String runId, WatchRunResponse.Builder frame) {
        return logged(runId, store.append(runId, frame.build()));
    }

    /**
     * Stores a run in its terminal state together with its terminal frame,
     * then prunes and wakes as {@link #append} does.
     *
     * @param run the run in its terminal state
     * @param frame the terminal frame; the sequence is assigned
     * @return the frame as logged
     */
    WatchRunResponse end(Run run, WatchRunResponse.Builder frame) {
        return logged(run.getRunId(), store.end(run, frame.build()));
    }

    private WatchRunResponse logged(String runId, WatchRunResponse logged) {
        if (logged.getSequence() > frames && logged.getSequence() % pruned == 0) {
            store.prune(runId, logged.getSequence() - frames);
        }
        synchronized (appended) {
            appended.notifyAll();
        }
        return logged;
    }

    /**
     * Streams a run's log from the asked position until its terminal frame,
     * or until the caller cancels. Position 0 is the oldest frame kept.
     *
     * @param request the run and where to start
     * @param runs reads a run as it stands
     * @param observer the call; completed after the terminal frame
     * @throws io.grpc.StatusRuntimeException OUT_OF_RANGE / RUN_LOG_PRUNED when the next frame was pruned
     */
    void watch(WatchRunRequest request, Function<String, Run> runs, StreamObserver<WatchRunResponse> observer) {
        Run run = runs.apply(request.getRunId());
        long sequence = request.getLiveOnly() ? run.getLastSequence() : request.getAfterSequence();
        Context context = Context.current();
        while (!context.isCancelled()) {
            List<WatchRunResponse> next = store.after(run.getRunId(), sequence, PAGE);
            for (WatchRunResponse frame : next) {
                if (sequence > 0 && frame.getSequence() != sequence + 1) {
                    throw pruned(runs.apply(run.getRunId()));
                }
                observer.onNext(frame);
                sequence = frame.getSequence();
                if (frame.hasCompleted()) {
                    observer.onCompleted();
                    return;
                }
            }
            if (next.isEmpty()) {
                Run now = runs.apply(run.getRunId());
                if (now.getState() != RunState.RUN_STATE_RUNNING && sequence >= now.getLastSequence()) {
                    observer.onCompleted();
                    return;
                }
                await();
            }
        }
    }

    private static StatusRuntimeException pruned(Run run) {
        return EntityErrors.reasoned(Status.Code.OUT_OF_RANGE, EntityErrors.RUN_LOG_PRUNED, "the log of run "
                + run.getRunId() + " starts at frame " + run.getFirstSequence(),
                Map.of("first_sequence", Long.toString(run.getFirstSequence())));
    }

    private void await() {
        synchronized (appended) {
            try {
                appended.wait(WAIT_MILLIS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw Status.CANCELLED.withDescription("interrupted while following a run").withCause(e)
                        .asRuntimeException();
            }
        }
    }
}
