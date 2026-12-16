package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.WatchRunRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.List;
import java.util.function.Function;

/**
 * The event logs of the runs: frames are appended to the store and the
 * watchers of a run are woken, so {@code WatchRun} replays a log and then
 * follows it until the run's terminal frame.
 */
final class RunLog {

    private static final int PAGE = 256;
    private static final long WAIT_MILLIS = 500;

    private final RunStore store;
    private final Object appended = new Object();

    /**
     * Creates the log over a store.
     *
     * @param store where the runs and their frames are kept
     */
    RunLog(RunStore store) {
        this.store = store;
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
     * Appends a frame to a run's log and wakes its watchers.
     *
     * @param runId the run
     * @param frame the frame; the sequence is assigned
     * @return the frame as logged
     */
    WatchRunResponse append(String runId, WatchRunResponse.Builder frame) {
        WatchRunResponse logged = store.append(runId, frame.build());
        synchronized (appended) {
            appended.notifyAll();
        }
        return logged;
    }

    /**
     * Streams a run's log from the asked position until its terminal frame,
     * or until the caller cancels.
     *
     * @param request the run and where to start
     * @param runs reads a run as it stands
     * @param observer the call; completed after the terminal frame
     */
    void watch(WatchRunRequest request, Function<String, Run> runs, StreamObserver<WatchRunResponse> observer) {
        Run run = runs.apply(request.getRunId());
        long sequence = request.getLiveOnly() ? run.getLastSequence() : request.getAfterSequence();
        Context context = Context.current();
        while (!context.isCancelled()) {
            List<WatchRunResponse> frames = store.after(run.getRunId(), sequence, PAGE);
            for (WatchRunResponse frame : frames) {
                observer.onNext(frame);
                sequence = frame.getSequence();
                if (frame.hasCompleted()) {
                    observer.onCompleted();
                    return;
                }
            }
            if (frames.isEmpty()) {
                Run now = runs.apply(run.getRunId());
                if (now.getState() != RunState.RUN_STATE_RUNNING && sequence >= now.getLastSequence()) {
                    observer.onCompleted();
                    return;
                }
                await();
            }
        }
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
