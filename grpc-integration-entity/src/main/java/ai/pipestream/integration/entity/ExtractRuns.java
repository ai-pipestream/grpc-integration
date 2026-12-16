package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.ReconcileRequest;
import ai.pipestream.integration.v1.ReconcileScopeRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Runs Extract runs: PRE hooks on EXTRACT, then one pass of the connector's
 * {@code Extract} on a thread of its own. Every frame is appended to the
 * run's log before anything reads it; every change is recorded on the
 * ledger, every entity error marks its row seen, the scopes the pass listed
 * in full are reconciled when asked or reswept, and the cursors are merged
 * into the checkpoint once the pass ended. A run the process stopped under
 * stays RUNNING in the store and runs its pass again when the store is
 * opened by the next process.
 */
final class ExtractRuns implements AutoCloseable {

    /** Reason of a start whose scope a RUNNING run of the connection covers. */
    static final String RUN_ACTIVE = "RUN_ACTIVE";

    private static final long CANCEL_WAIT_SECONDS = 30;

    /** A run this process is running. */
    private static final class Active {

        private final Run.Builder run;
        private final Context.CancellableContext context = Context.ROOT.withCancellation();
        private volatile boolean cancelled;
        private volatile Future<?> future;

        private Active(Run run) {
            this.run = run.toBuilder();
        }

        private synchronized Run snapshot() {
            return run.build();
        }
    }

    private final Connectors connectors;
    private final PreHooks hooks;
    private final EntityRecorder recorder;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final RunStore store;
    private final RunLog log;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<String, Active> active = new ConcurrentHashMap<>();
    private volatile boolean closing;

    /**
     * Creates the runner.
     *
     * @param connectors resolves the saved connections
     * @param hooks runs the PRE hooks
     * @param recorder records the changes
     * @param ledgerWrite begins passes, marks rows seen, reconciles and stores checkpoints
     * @param ledger reads the checkpoint
     * @param log the store and log of the runs
     */
    ExtractRuns(Connectors connectors, PreHooks hooks, EntityRecorder recorder,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger, RunLog log) {
        this.connectors = connectors;
        this.hooks = hooks;
        this.recorder = recorder;
        this.ledgerWrite = ledgerWrite;
        this.ledger = ledger;
        this.store = log.store();
        this.log = log;
    }

    /**
     * Starts a run: checks the request, runs the PRE hooks and starts the pass.
     *
     * @param request the run to start
     * @return the run, RUNNING
     */
    Run start(StartExtractRequest request) {
        Connectors.Resolved connection = connectors.saved(request.getConnectionId());
        for (EntityRef scope : request.getScopeList()) {
            EntityGrpcService.sameConnection(scope, connection, "scope");
        }
        Set<String> declared = new HashSet<>();
        connection.registration().getConnector().getKindsList().forEach(kind -> declared.add(kind.getKind()));
        for (String kind : request.getKindsList()) {
            if (!declared.contains(kind)) {
                throw EntityErrors.invalid("connector " + connection.connectorId() + " declares no kind " + kind);
            }
        }
        List<HookOutcome> outcomes = new ArrayList<>();
        hooks.run(new PreHooks.Call(Action.ACTION_EXTRACT, connection.connectorId(), request.getConnectionId(),
                Set.copyOf(request.getKindsList()), "", request), outcomes::add);
        Active run;
        synchronized (active) {
            refuseOverlap(request);
            run = new Active(Run.newBuilder().setRunId("run-" + UUID.randomUUID())
                    .setConnectionId(request.getConnectionId()).setKind(RunKind.RUN_KIND_EXTRACT)
                    .setState(RunState.RUN_STATE_RUNNING).setRequest(request).setStartedAt(now()).build());
            store.put(run.snapshot());
            active.put(run.snapshot().getRunId(), run);
        }
        for (HookOutcome outcome : outcomes) {
            log.append(run.snapshot().getRunId(), WatchRunResponse.newBuilder().setHook(outcome));
        }
        launch(run);
        return current(run.snapshot().getRunId());
    }

    /** Starts the pass of every EXTRACT run the store holds as RUNNING and this process is not running. */
    void resumeInterrupted() {
        for (Run run : store.all()) {
            if (run.getKind() == RunKind.RUN_KIND_EXTRACT && run.getState() == RunState.RUN_STATE_RUNNING
                    && !active.containsKey(run.getRunId())) {
                Active resumed = new Active(run);
                active.put(run.getRunId(), resumed);
                launch(resumed);
            }
        }
    }

    /**
     * The current state of a run.
     *
     * @param runId the run
     * @return the run, with its counts so far while it runs
     */
    Run current(String runId) {
        Run stored = store.get(runId).orElseThrow(() -> EntityErrors.notFound("run " + runId));
        Active running = active.get(runId);
        return running == null ? stored
                : running.snapshot().toBuilder().setLastSequence(stored.getLastSequence()).build();
    }

    /**
     * Every run, newest first, as {@link #current} reads it.
     *
     * @return the runs
     */
    List<Run> all() {
        List<Run> all = new ArrayList<>();
        for (Run run : store.all()) {
            Active running = active.get(run.getRunId());
            all.add(running == null ? run
                    : running.snapshot().toBuilder().setLastSequence(run.getLastSequence()).build());
        }
        return all;
    }

    /**
     * Cancels a run and waits for its pass to stop.
     *
     * @param runId the run
     * @return the run, CANCELLED or in the terminal state it had reached
     */
    Run cancel(String runId) {
        Run stored = current(runId);
        Active running = active.get(runId);
        if (running == null) {
            if (stored.getState() == RunState.RUN_STATE_RUNNING) {
                Active interrupted = new Active(stored);
                interrupted.cancelled = true;
                finish(interrupted, RunState.RUN_STATE_CANCELLED, null);
            }
            return current(runId);
        }
        running.cancelled = true;
        running.context.cancel(null);
        try {
            Future<?> future = running.future;
            if (future != null) {
                future.get(CANCEL_WAIT_SECONDS, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            // the run's own thread records how the pass ended; the run is read below as it stands
        }
        return current(runId);
    }

    /** Stops every pass without ending its run, so the next process runs it again. */
    @Override
    public void close() {
        closing = true;
        for (Active running : active.values()) {
            running.context.cancel(null);
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
    }

    private void refuseOverlap(StartExtractRequest request) {
        for (Active running : active.values()) {
            Run run = running.snapshot();
            if (run.getConnectionId().equals(request.getConnectionId())
                    && overlaps(scopes(run), request.getScopeList())) {
                throw EntityErrors.reasoned(Status.Code.FAILED_PRECONDITION, RUN_ACTIVE, "run " + run.getRunId()
                        + " is running over that scope", Map.of("run_id", run.getRunId()));
            }
        }
    }

    private static List<EntityRef> scopes(Run run) {
        return run.getKind() == RunKind.RUN_KIND_WATCH ? run.getWatchRequest().getScopeList()
                : run.getRequest().getScopeList();
    }

    /** Two scope lists overlap when either covers the whole connection or they share a container. */
    private static boolean overlaps(List<EntityRef> first, List<EntityRef> second) {
        return first.isEmpty() || second.isEmpty() || first.stream().anyMatch(second::contains);
    }

    private void launch(Active run) {
        run.future = executor.submit(() -> execute(run));
    }

    private void execute(Active run) {
        try {
            run.context.run(() -> pass(run));
        } catch (RuntimeException e) {
            if (closing) {
                return;
            }
            if (run.cancelled) {
                finish(run, RunState.RUN_STATE_CANCELLED, null);
            } else {
                finish(run, RunState.RUN_STATE_FAILED, StatusProto.fromThrowable(failure(e)));
            }
        }
    }

    private static Throwable failure(RuntimeException e) {
        return e instanceof StatusRuntimeException ? e
                : Status.INTERNAL.withDescription(String.valueOf(e.getMessage())).withCause(e).asRuntimeException();
    }

    /** Runs the one pass of a run, from BeginPass to the checkpoint. */
    private void pass(Active run) {
        Run started = run.snapshot();
        StartExtractRequest request = started.getRequest();
        Connectors.Resolved connection = connectors.saved(started.getConnectionId());
        long begin = ledgerWrite.beginPass(BeginPassRequest.newBuilder()
                .setConnectionId(started.getConnectionId()).setRunId(started.getRunId()).build()).getPosition();
        update(run, builder -> builder.setBeginPosition(begin));
        ExtractRequest.Builder extract = ExtractRequest.newBuilder().setConnection(connection.context())
                .addAllScope(request.getScopeList()).addAllKinds(request.getKindsList())
                .addAllSince(since(request)).setMetadataOnly(request.getMetadataOnly())
                .setRunId(started.getRunId()).setIncludeSecurity(request.getIncludeSecurity())
                .setOnExpiredCursor(request.getOnExpiredCursor());
        if (request.hasOptions()) {
            extract.setOptions(request.getOptions());
        }
        EntityRecorder.Source source = new EntityRecorder.Source(connection.registration(),
                started.getConnectionId(), started.getRunId(),
                request.hasOptions() ? request.getOptions() : Any.getDefaultInstance());
        List<ScopeCompleted> markers = new ArrayList<>();
        PassCompleted completed = null;
        Iterator<ExtractResponse> frames = connection.connector().extract(extract.build());
        while (frames.hasNext()) {
            ExtractEvent event = frames.next().getEvent();
            switch (event.getEventCase()) {
                case CHANGE -> record(run, source, event.getChange());
                case ENTITY_ERROR -> entityError(run, event.getEntityError());
                case SCOPE_COMPLETED -> {
                    markers.add(event.getScopeCompleted());
                    connectorFrame(run, event);
                }
                case PASS_COMPLETED -> {
                    completed = event.getPassCompleted();
                    connectorFrame(run, event);
                }
                case SOURCE_EVENT -> connectorFrame(run, event);
                default -> throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                        + " sent an Extract frame with no event").asRuntimeException();
            }
        }
        if (completed == null) {
            throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " ended the Extract stream with no PassCompleted").asRuntimeException();
        }
        int reconciled = reconcile(started, markers, begin);
        List<ScopeCursor> cursors = completed.getCursorsList();
        update(run, builder -> builder.setReconciled(reconciled).clearCursors().addAllCursors(cursors));
        ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder().setBeginPosition(begin)
                .setCheckpoint(Checkpoint.newBuilder().setConnectionId(started.getConnectionId())
                        .setRunId(started.getRunId()).addAllCursors(cursors)).build());
        update(run, builder -> builder.setCheckpointStored(true));
        finish(run, RunState.RUN_STATE_COMPLETED, null);
    }

    /** The cursors a pass starts from: the request's, the stored checkpoint's when resuming, or none. */
    private List<ScopeCursor> since(StartExtractRequest request) {
        if (request.getSinceCount() > 0) {
            return request.getSinceList();
        }
        if (!request.getResume()) {
            return List.of();
        }
        List<ScopeCursor> stored = ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(request.getConnectionId()).build()).getCheckpoint().getCursorsList();
        if (request.getScopeCount() == 0) {
            return stored;
        }
        return stored.stream().filter(cursor -> request.getScopeList().contains(cursor.getScope())).toList();
    }

    private void record(Active run, EntityRecorder.Source source, Change change) {
        List<Change> recorded;
        try {
            recorded = recorder.record(source, change);
        } catch (EntityRecorder.RefusedEntity e) {
            entityError(run, e.error());
            return;
        }
        for (Change one : recorded) {
            update(run, builder -> builder.putEntityCounts(one.getEntity().getRef().getKind(),
                    builder.getEntityCountsOrDefault(one.getEntity().getRef().getKind(), 0) + 1));
            connectorFrame(run, ExtractEvent.newBuilder().setChange(one).build());
        }
    }

    /** Logs an entity error, counts it and marks the entity's row seen so a reconcile leaves it. */
    private void entityError(Active run, EntityError error) {
        update(run, builder -> builder.setErrors(builder.getErrors() + 1));
        connectorFrame(run, ExtractEvent.newBuilder().setEntityError(error).build());
        if (!error.getRef().getNativeId().isEmpty()) {
            ledgerWrite.markAssetSeen(MarkAssetSeenRequest.newBuilder().setRef(error.getRef())
                    .setRunId(run.snapshot().getRunId()).build());
        }
    }

    /**
     * Reconciles the kinds each marker listed in full, when the request asks
     * or the scope was reswept.
     *
     * @return the rows marked deleted
     */
    private int reconcile(Run run, List<ScopeCompleted> markers, long begin) {
        int deleted = 0;
        for (ScopeCompleted marker : markers) {
            if (marker.getEnumeratedKindsCount() == 0 || !(run.getRequest().getReconcile() || marker.getReswept())) {
                continue;
            }
            if (marker.hasScope()) {
                ReconcileScopeRequest.Builder scoped = ReconcileScopeRequest.newBuilder()
                        .setConnectionId(run.getConnectionId()).setRunId(run.getRunId())
                        .addAllKinds(marker.getEnumeratedKindsList()).setScope(marker.getScope())
                        .setBeginPosition(begin);
                if (marker.hasStartedAt()) {
                    scoped.setObservedAt(marker.getStartedAt());
                }
                deleted += drain(ledgerWrite.reconcileScope(scoped.build()));
            } else {
                ReconcileRequest.Builder whole = ReconcileRequest.newBuilder().setConnectionId(run.getConnectionId())
                        .setRunId(run.getRunId()).addAllKinds(marker.getEnumeratedKindsList())
                        .setBeginPosition(begin);
                if (marker.hasStartedAt()) {
                    whole.setObservedAt(marker.getStartedAt());
                }
                deleted += drain(ledgerWrite.reconcile(whole.build()));
            }
        }
        return deleted;
    }

    private static int drain(Iterator<?> rows) {
        int count = 0;
        while (rows.hasNext()) {
            rows.next();
            count++;
        }
        return count;
    }

    private void connectorFrame(Active run, ExtractEvent event) {
        log.append(run.snapshot().getRunId(), WatchRunResponse.newBuilder().setConnector(event));
    }

    /** Ends a run: logs its terminal frame, then sets and stores its terminal state. */
    private void finish(Active run, RunState state, com.google.rpc.Status error) {
        Run.Builder ended = run.snapshot().toBuilder().setState(state).setFinishedAt(now());
        if (error != null) {
            ended.setError(error);
        }
        Run done = ended.build();
        log.append(done.getRunId(), WatchRunResponse.newBuilder().setCompleted(ExtractCompleted.newBuilder()
                .setRunId(done.getRunId()).addAllCursors(done.getCursorsList())
                .setCheckpointStored(done.getCheckpointStored()).putAllEntityCounts(done.getEntityCountsMap())
                .setErrors(done.getErrors()).setReconciled(done.getReconciled()).setState(state)
                .setPasses(state == RunState.RUN_STATE_COMPLETED ? 1 : 0)));
        update(run, builder -> builder.clear().mergeFrom(done));
        store.put(done);
        active.remove(done.getRunId());
    }

    private static void update(Active run, Consumer<Run.Builder> change) {
        synchronized (run) {
            change.accept(run.run);
        }
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}
