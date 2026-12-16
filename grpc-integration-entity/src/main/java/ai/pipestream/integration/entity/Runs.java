package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractCompleted;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.ExtractRequest;
import ai.pipestream.integration.v1.ExtractResponse;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.RunState;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.StartExtractRequest;
import ai.pipestream.integration.v1.StartWatchRequest;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Any;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Runs Extract and watch runs, each on a thread of its own after the PRE
 * hooks on its action. An Extract run is one pass of the connector's
 * {@code Extract}; a watch run is the connector's {@code WatchChanges}
 * feed ({@link WatchFeed}) until it is cancelled. Every frame is appended
 * to the run's log before anything reads it. A connection has at most one
 * RUNNING run per scope. A run the process stopped under stays RUNNING in
 * the store and starts again when the store is opened by the next process:
 * an Extract run reads its pass again, a watch run opens its feed from the
 * stored checkpoint. When a sink binding with resolve_access delivers the
 * connection, its stale access is refreshed before the run reads anything.
 */
final class Runs implements AutoCloseable {

    /** Reason of a start whose scope a RUNNING run of the connection covers. */
    static final String RUN_ACTIVE = "RUN_ACTIVE";
    /** Reason of a watch start on a connector with no change feed. */
    static final String ACTION_UNSUPPORTED = "ACTION_UNSUPPORTED";

    private static final long CANCEL_WAIT_SECONDS = 30;

    private final Connectors connectors;
    private final PreHooks hooks;
    private final PassSteps steps;
    private final WatchFeed feeds;
    private final RunStore store;
    private final RunLog log;
    private final AccessRefresh accessRefresh;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<String, ActiveRun> active = new ConcurrentHashMap<>();
    private volatile boolean closing;

    /**
     * Creates the runner.
     *
     * @param connectors resolves the saved connections
     * @param hooks runs the PRE hooks
     * @param postHooks runs the POST hooks on each recorded change
     * @param recorder records the changes
     * @param ledgerWrite begins passes, marks rows seen, reconciles and stores checkpoints
     * @param ledger reads the checkpoint
     * @param ledgerWatch watches the ledger for deleted scopes under a watch run
     * @param log the store and log of the runs
     * @param accessRefresh refreshes the connection's access when a run starts or resumes
     */
    Runs(Connectors connectors, PreHooks hooks, PostHooks postHooks, EntityRecorder recorder,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger, LedgerServiceGrpc.LedgerServiceStub ledgerWatch,
            RunLog log, AccessRefresh accessRefresh) {
        this.accessRefresh = accessRefresh;
        this.connectors = connectors;
        this.hooks = hooks;
        this.steps = new PassSteps(recorder, postHooks, ledgerWrite, ledger, log);
        this.feeds = new WatchFeed(connectors, steps, log, ledgerWatch);
        this.store = log.store();
        this.log = log;
    }

    /**
     * Starts an Extract run: checks the request, runs the PRE hooks and starts the pass.
     *
     * @param request the run to start
     * @return the run, RUNNING
     */
    Run startExtract(StartExtractRequest request) {
        Connectors.Resolved connection = checked(request.getConnectionId(), request.getScopeList(),
                request.getKindsList());
        List<HookOutcome> outcomes = preHooks(Action.ACTION_EXTRACT, connection, request.getKindsList(), request);
        ActiveRun run = begin(Run.newBuilder().setConnectionId(request.getConnectionId())
                .setKind(RunKind.RUN_KIND_EXTRACT).setRequest(request), request.getScopeList(), outcomes);
        launch(run, () -> extract(run));
        return current(run.runId());
    }

    /**
     * Starts a watch run: checks the request, runs the PRE hooks and opens the feed.
     *
     * @param request the run to start
     * @return the run, RUNNING
     */
    Run startWatch(StartWatchRequest request) {
        Connectors.Resolved connection = checked(request.getConnectionId(), request.getScopeList(),
                request.getKindsList());
        boolean feed = connection.registration().getConnector().getKindsList().stream()
                .anyMatch(kind -> kind.getActionsList().stream()
                        .anyMatch(support -> support.getAction() == Action.ACTION_WATCH));
        if (!feed) {
            throw EntityErrors.reasoned(Status.Code.UNIMPLEMENTED, ACTION_UNSUPPORTED, "connector "
                    + connection.connectorId() + " has no change feed", Map.of());
        }
        List<HookOutcome> outcomes = preHooks(Action.ACTION_WATCH, connection, request.getKindsList(), request);
        ActiveRun run = begin(Run.newBuilder().setConnectionId(request.getConnectionId())
                .setKind(RunKind.RUN_KIND_WATCH).setWatchRequest(request), request.getScopeList(), outcomes);
        launch(run, () -> feeds.run(run, true));
        return current(run.runId());
    }

    /** Starts every run the store holds as RUNNING and this process is not running. */
    void resumeInterrupted() {
        for (Run run : store.all()) {
            if (run.getState() == RunState.RUN_STATE_RUNNING && !active.containsKey(run.getRunId())) {
                ActiveRun resumed = new ActiveRun(run);
                active.put(run.getRunId(), resumed);
                launch(resumed, run.getKind() == RunKind.RUN_KIND_WATCH ? () -> feeds.run(resumed, false)
                        : () -> extract(resumed));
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
        return withActive(stored);
    }

    /**
     * Every run, newest first, as {@link #current} reads it.
     *
     * @return the runs
     */
    List<Run> all() {
        List<Run> all = new ArrayList<>();
        for (Run run : store.all()) {
            all.add(withActive(run));
        }
        return all;
    }

    /** The run as it stands; an active run's state and last sequence are read together under its lock. */
    private Run withActive(Run stored) {
        ActiveRun running = active.get(stored.getRunId());
        if (running == null) {
            return stored;
        }
        synchronized (running) {
            long lastSequence = store.get(stored.getRunId()).map(Run::getLastSequence)
                    .orElse(stored.getLastSequence());
            return running.snapshot().toBuilder().setLastSequence(lastSequence).build();
        }
    }

    /**
     * Cancels a run and waits for it to stop.
     *
     * @param runId the run
     * @return the run, CANCELLED or in the terminal state it had reached
     */
    Run cancel(String runId) {
        Run stored = current(runId);
        ActiveRun running = active.get(runId);
        if (running == null) {
            if (stored.getState() == RunState.RUN_STATE_RUNNING) {
                ActiveRun interrupted = new ActiveRun(stored);
                interrupted.cancelled = true;
                finish(interrupted, RunState.RUN_STATE_CANCELLED, null);
            }
            return current(runId);
        }
        running.cancelled = true;
        running.context.cancel(null);
        try {
            if (running.future != null) {
                running.future.get(CANCEL_WAIT_SECONDS, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            // the run's own thread records how it ended; the run is read below as it stands
        }
        return current(runId);
    }

    /** Stops every run without ending it, so the next process starts it again. */
    @Override
    public void close() {
        closing = true;
        for (ActiveRun running : active.values()) {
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

    /** Resolves the connection and checks the scopes and kinds of a start. */
    private Connectors.Resolved checked(String connectionId, List<EntityRef> scopes, List<String> kinds) {
        Connectors.Resolved connection = connectors.saved(connectionId);
        for (EntityRef scope : scopes) {
            EntityGrpcService.sameConnection(scope, connection, "scope");
        }
        Set<String> declared = new HashSet<>();
        connection.registration().getConnector().getKindsList().forEach(kind -> declared.add(kind.getKind()));
        for (String kind : kinds) {
            if (!declared.contains(kind)) {
                throw EntityErrors.invalid("connector " + connection.connectorId() + " declares no kind " + kind);
            }
        }
        return connection;
    }

    private List<HookOutcome> preHooks(Action action, Connectors.Resolved connection, List<String> kinds,
            Message request) {
        List<HookOutcome> outcomes = new ArrayList<>();
        hooks.run(new PreHooks.Call(action, connection.connectorId(), connection.connection().getConnectionId(),
                Set.copyOf(kinds), "", request), outcomes::add);
        return outcomes;
    }

    /** Creates and stores a RUNNING run unless one of the connection covers its scope, then logs the hook outcomes. */
    private ActiveRun begin(Run.Builder run, List<EntityRef> scopes, List<HookOutcome> outcomes) {
        ActiveRun started;
        synchronized (active) {
            refuseOverlap(run.getConnectionId(), scopes);
            started = new ActiveRun(run.setRunId("run-" + UUID.randomUUID()).setState(RunState.RUN_STATE_RUNNING)
                    .setStartedAt(now()).build());
            store.put(started.snapshot());
            active.put(started.runId(), started);
        }
        for (HookOutcome outcome : outcomes) {
            log.append(started.runId(), WatchRunResponse.newBuilder().setHook(outcome));
        }
        return started;
    }

    private void refuseOverlap(String connectionId, List<EntityRef> scopes) {
        for (ActiveRun running : active.values()) {
            Run run = running.snapshot();
            if (!running.ended && run.getConnectionId().equals(connectionId) && overlaps(scopes(run), scopes)) {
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

    private void launch(ActiveRun run, Runnable body) {
        run.future = executor.submit(() -> execute(run, body));
    }

    private void execute(ActiveRun run, Runnable body) {
        try {
            run.context.run(() -> {
                accessRefresh.connection(run.snapshot().getConnectionId());
                body.run();
            });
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

    /** Runs the one pass of an Extract run, from BeginPass to the checkpoint. */
    private void extract(ActiveRun run) {
        Run started = run.snapshot();
        StartExtractRequest request = started.getRequest();
        Connectors.Resolved connection = connectors.saved(started.getConnectionId());
        PassSteps.Pass pass = steps.begin(run, new EntityRecorder.Source(connection.registration(),
                started.getConnectionId(), started.getRunId(),
                request.hasOptions() ? request.getOptions() : Any.getDefaultInstance()),
                new PostHooks.Trigger(Action.ACTION_EXTRACT, request));
        ExtractRequest.Builder extract = ExtractRequest.newBuilder().setConnection(connection.context())
                .addAllScope(request.getScopeList()).addAllKinds(request.getKindsList())
                .addAllSince(since(request)).setMetadataOnly(request.getMetadataOnly())
                .setRunId(started.getRunId()).setIncludeSecurity(request.getIncludeSecurity())
                .setOnExpiredCursor(request.getOnExpiredCursor());
        if (request.hasOptions()) {
            extract.setOptions(request.getOptions());
        }
        PassCompleted completed = null;
        Iterator<ExtractResponse> frames = connection.connector().extract(extract.build());
        while (frames.hasNext()) {
            ExtractEvent event = frames.next().getEvent();
            switch (event.getEventCase()) {
                case CHANGE -> steps.record(pass, event.getChange());
                case ENTITY_ERROR -> steps.entityError(pass, event.getEntityError());
                case SCOPE_COMPLETED -> steps.marker(pass, event.getScopeCompleted());
                case PASS_COMPLETED -> {
                    completed = event.getPassCompleted();
                    steps.frame(run, event);
                }
                case SOURCE_EVENT -> steps.frame(run, event);
                default -> throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                        + " sent an Extract frame with no event").asRuntimeException();
            }
        }
        if (completed == null) {
            throw Status.INTERNAL.withDescription("connector " + connection.connectorId()
                    + " ended the Extract stream with no PassCompleted").asRuntimeException();
        }
        int reconciled = steps.reconcile(pass, request.getReconcile());
        List<ScopeCursor> cursors = completed.getCursorsList();
        run.update(builder -> builder.setReconciled(reconciled).clearCursors().addAllCursors(cursors));
        steps.checkpoint(pass, cursors);
        run.update(builder -> builder.setCheckpointStored(true));
        finish(run, RunState.RUN_STATE_COMPLETED, null);
    }

    /** The cursors an Extract pass starts from: the request's, the stored checkpoint's when resuming, or none. */
    private List<ScopeCursor> since(StartExtractRequest request) {
        if (request.getSinceCount() > 0) {
            return request.getSinceList();
        }
        if (!request.getResume()) {
            return List.of();
        }
        return steps.stored(request.getConnectionId(), request.getScopeList());
    }

    /**
     * Ends a run: releases its scope, logs its terminal frame and sets its
     * terminal state together under the run's lock, then stores it.
     */
    private void finish(ActiveRun run, RunState state, com.google.rpc.Status error) {
        run.ended = true;
        Run.Builder ended = run.snapshot().toBuilder().setState(state).setFinishedAt(now());
        if (error != null) {
            ended.setError(error);
        }
        Run done = ended.build();
        boolean watch = done.getKind() == RunKind.RUN_KIND_WATCH;
        synchronized (run) {
            log.append(done.getRunId(), WatchRunResponse.newBuilder().setCompleted(ExtractCompleted.newBuilder()
                    .setRunId(done.getRunId()).addAllCursors(done.getCursorsList())
                    .setCheckpointStored(watch ? done.getPasses() > 0 : done.getCheckpointStored())
                    .putAllEntityCounts(done.getEntityCountsMap()).setErrors(done.getErrors())
                    .setReconciled(done.getReconciled()).setState(state)
                    .setPasses(watch ? done.getPasses() : state == RunState.RUN_STATE_COMPLETED ? 1 : 0)));
            run.update(builder -> builder.clear().mergeFrom(done));
        }
        store.put(done);
        active.remove(done.getRunId());
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}
