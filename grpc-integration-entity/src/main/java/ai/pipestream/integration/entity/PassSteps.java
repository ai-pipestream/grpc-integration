package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.PutCheckpointResponse;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The ledger steps of a pass, shared by Extract and watch runs: BeginPass,
 * recording each change, marking the row of an entity error seen,
 * reconciling at each scope marker what it listed in full and merging the
 * pass's cursors into the checkpoint, a marker's at the marker and those of
 * the pass_completed at the end of the pass. A marker the pass reconciles
 * that reports a full sweep ({@code full_sweep_at}, {@code reswept}) dates
 * its scope: its time is merged as the scope's {@code full_sweep_at}, with
 * the marker's cursor or, when it carries none, beside the cursor stored
 * for the scope. Any other cursor keeps the time stored for its scope, and
 * an empty one of the pass_completed removes the scope's entry. Every frame
 * is appended to the run's log; counts and merged entries go to the run and
 * to the pass. Where a pass began and its scope markers are kept in the run
 * store.
 */
final class PassSteps {

    /** Which markers of a pass are reconciled, besides those of reswept scopes. */
    enum Reconciling {
        /** Every marker. */
        EVERY_MARKER,
        /** The markers of the scopes a watch stream swept in full, which carry {@code full_sweep_at}. */
        FULL_SWEEP_MARKERS,
        /** No other marker. */
        RESWEPT_SCOPES_ONLY
    }

    /** One pass of a run: what its rows are recorded under and what it recorded so far. */
    static final class Pass {

        private final ActiveRun run;
        private final EntityRecorder.Source source;
        private final PostHooks.Trigger trigger;
        private final Reconciling reconciling;
        private final long begin;
        private final Map<String, Long> counts = new LinkedHashMap<>();
        /** The entries merged so far, by scope. */
        private final Map<EntityRef, ScopeCursor> cursors = new LinkedHashMap<>();
        private int errors;
        private int reconciled;

        private Pass(ActiveRun run, EntityRecorder.Source source, PostHooks.Trigger trigger,
                Reconciling reconciling, long begin) {
            this.run = run;
            this.source = source;
            this.trigger = trigger;
            this.reconciling = reconciling;
            this.begin = begin;
        }

        /**
         * The id the pass's rows are recorded under.
         *
         * @return the run id, or the pass id of a watch run
         */
        String passRunId() {
            return source.runId();
        }

        /**
         * The position the pass began at.
         *
         * @return BeginPassResponse.position
         */
        long begin() {
            return begin;
        }

        /**
         * Changes recorded per kind in this pass.
         *
         * @return the counts
         */
        Map<String, Long> counts() {
            return counts;
        }

        /**
         * Entity errors in this pass.
         *
         * @return the count
         */
        int errors() {
            return errors;
        }

        /**
         * Rows the pass's reconciles marked deleted so far.
         *
         * @return the count
         */
        int reconciled() {
            return reconciled;
        }

        /**
         * The entries of the pass merged into the checkpoint so far, the last one of each scope.
         *
         * @return the entries
         */
        Collection<ScopeCursor> cursors() {
            return cursors.values();
        }
    }

    private final EntityRecorder recorder;
    private final PostHooks hooks;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final RunLog log;
    private final MarkerReconciler reconciler;

    /**
     * Creates the steps.
     *
     * @param recorder records the changes
     * @param hooks runs the POST hooks on each recorded change
     * @param ledgerWrite begins passes, marks rows seen, reconciles and stores checkpoints
     * @param ledger reads the checkpoint
     * @param log the store and log of the runs
     */
    PassSteps(EntityRecorder recorder, PostHooks hooks,
            LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger, RunLog log) {
        this.recorder = recorder;
        this.hooks = hooks;
        this.ledgerWrite = ledgerWrite;
        this.ledger = ledger;
        this.log = log;
        this.reconciler = new MarkerReconciler(ledgerWrite, recorder);
    }

    /**
     * Begins a pass on the ledger, keeps its position and sets the run's begin_position to it.
     *
     * @param run the run
     * @param source what the pass's changes are recorded under
     * @param trigger the action the POST hooks are told about
     * @param reconciling which markers of the pass are reconciled
     * @return the pass
     */
    Pass begin(ActiveRun run, EntityRecorder.Source source, PostHooks.Trigger trigger, Reconciling reconciling) {
        long begin = ledgerWrite.beginPass(BeginPassRequest.newBuilder().setConnectionId(source.connectionId())
                .setRunId(source.runId()).build()).getPosition();
        log.store().beginPass(source.runId(), source.connectionId(), begin);
        run.update(builder -> builder.setBeginPosition(begin));
        return new Pass(run, source, trigger, reconciling, begin);
    }

    /**
     * The checkpoint entries a run that has recorded no whole pass opens its
     * connector stream from: those its start asked for, or with
     * {@code resume} every stored entry of the connection, and, for each
     * scope the run has merged an entry of, what the checkpoint holds now,
     * which is nothing once the scope's row was deleted or the connector
     * started the scope over.
     *
     * @param run the run
     * @param asked the cursors of its request, which override {@code resume}
     * @param resume whether the request starts from the stored checkpoint
     * @return the entries; empty = in full
     */
    List<ScopeCursor> since(Run run, List<ScopeCursor> asked, boolean resume) {
        List<ScopeCursor> stored = stored(run.getConnectionId());
        List<ScopeCursor> start = asked.isEmpty() && resume ? stored : asked;
        if (run.getCursorsCount() == 0) {
            return start;
        }
        Map<EntityRef, ScopeCursor> since = byScope(start);
        Map<EntityRef, ScopeCursor> now = byScope(stored);
        for (ScopeCursor merged : run.getCursorsList()) {
            ScopeCursor held = now.get(merged.getScope());
            if (held == null) {
                since.remove(merged.getScope());
            } else {
                since.put(merged.getScope(), held);
            }
        }
        return List.copyOf(since.values());
    }

    /**
     * The entries an Extract stream is sent, of those a run opens from: all
     * but the ones that hold no cursor and only date their scope's full
     * sweep.
     *
     * @param since the entries the run opens from
     * @return the entries with a cursor, and those with neither a cursor nor a time
     */
    static List<ScopeCursor> withoutTimesAlone(List<ScopeCursor> since) {
        return since.stream().filter(cursor -> !cursor.getCursor().isEmpty() || !cursor.hasFullSweepAt()).toList();
    }

    /**
     * The stored checkpoint entries of a connection, whatever scopes a run
     * names: the connector uses those of what it reads. An entry with an
     * empty cursor only dates the full sweep of its scope.
     *
     * @param connectionId the connection
     * @return the entries
     */
    List<ScopeCursor> stored(String connectionId) {
        return ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(connectionId).build()).getCheckpoint().getCursorsList();
    }

    /**
     * Records a change, logs what was recorded and runs the POST hooks on
     * it, logging their outcomes and derived changes; a refused entity is
     * handled as an entity error.
     *
     * @param pass the pass
     * @param change the change as the connector sent it
     * @throws io.grpc.StatusRuntimeException HOOK_FAILED when a hook that fails the action failed
     */
    void record(Pass pass, Change change) {
        List<EntityRecorder.Recorded> recorded;
        try {
            recorded = recorder.record(pass.source, change);
        } catch (EntityRecorder.RefusedEntity e) {
            entityError(pass, e.error());
            return;
        }
        String runId = pass.run.runId();
        PostHooks.Results results = new PostHooks.Results(
                outcome -> log.append(runId, WatchRunResponse.newBuilder().setHook(outcome)),
                derived -> log.append(runId, WatchRunResponse.newBuilder().setDerived(derived)));
        for (EntityRecorder.Recorded one : recorded) {
            String kind = one.change().getEntity().getRef().getKind();
            pass.counts.merge(kind, 1L, Long::sum);
            pass.run.update(builder -> builder.putEntityCounts(kind, builder.getEntityCountsOrDefault(kind, 0) + 1));
            frame(pass.run, ExtractEvent.newBuilder().setChange(one.change()).build());
            hooks.run(pass.trigger, pass.source, one, results);
        }
    }

    /**
     * Logs an entity error, counts it and marks the entity's row seen so a reconcile leaves it.
     *
     * @param pass the pass
     * @param error the error
     */
    void entityError(Pass pass, EntityError error) {
        pass.errors++;
        pass.run.update(builder -> builder.setErrors(builder.getErrors() + 1));
        frame(pass.run, ExtractEvent.newBuilder().setEntityError(error).build());
        if (!error.getRef().getNativeId().isEmpty()) {
            ledgerWrite.markAssetSeen(MarkAssetSeenRequest.newBuilder().setRef(error.getRef())
                    .setRunId(pass.passRunId()).build());
        }
    }

    /**
     * Logs a scope marker and keeps it under the pass's id, reconciles it if
     * the pass reconciles it, merges into the checkpoint the cursor it
     * carries and, when the pass reconciles it and it reports a full sweep,
     * the time of that sweep, and stores the run. A marker with neither
     * merges nothing.
     *
     * @param pass the pass, whose changes before the marker are recorded
     * @param marker the marker
     * @return false when the merge left the scope out, because its row was deleted since the pass began
     */
    boolean marker(Pass pass, ScopeCompleted marker) {
        log.store().addMarker(pass.passRunId(), marker);
        frame(pass.run, ExtractEvent.newBuilder().setScopeCompleted(marker).build());
        ScopeCursor.Builder entry = ScopeCursor.newBuilder().setCursor(marker.getCursor());
        if (marker.hasScope()) {
            entry.setScope(marker.getScope());
        }
        if (reconcile(pass, marker)) {
            if (marker.hasFullSweepAt()) {
                entry.setFullSweepAt(marker.getFullSweepAt());
            } else if (marker.getReswept()) {
                entry.setFullSweepAt(marker.hasCompletedAt() ? marker.getCompletedAt() : now());
            }
        }
        boolean whole = marker.getCursor().isEmpty() && !entry.hasFullSweepAt() || merge(pass, List.of(entry.build()));
        log.store().put(pass.run.snapshot());
        return whole;
    }

    /**
     * Ends a pass: merges the cursors of its pass_completed into the
     * checkpoint, where one replaces the cursor a marker carried for its
     * scope and keeps its time, and an empty one removes the scope's entry.
     *
     * @param pass the pass
     * @param completed its pass_completed
     * @return false when the merge left a scope out, because its row was deleted since the pass began
     */
    boolean complete(Pass pass, PassCompleted completed) {
        return merge(pass, byScope(completed.getCursorsList()).values().stream()
                .map(cursor -> cursor.toBuilder().clearFullSweepAt().build()).toList());
    }

    /**
     * Appends a connector frame to the run's log.
     *
     * @param run the run
     * @param event the frame
     */
    void frame(ActiveRun run, ExtractEvent event) {
        log.append(run.runId(), WatchRunResponse.newBuilder().setConnector(event));
    }

    /**
     * Reconciles the kinds a marker listed in full when the pass reconciles the marker.
     *
     * @return true when the pass reconciles the marker, whether or not it listed a kind in full
     */
    private boolean reconcile(Pass pass, ScopeCompleted marker) {
        if (!reconciles(pass.reconciling, marker)) {
            return false;
        }
        ConnectorRegistration registration = pass.source.registration();
        List<String> listed = MarkerReconciler.listed(registration, marker);
        if (listed.isEmpty()) {
            return true;
        }
        int deleted = reconciler.reconcile(registration, new RunStore.Pass(pass.passRunId(),
                pass.source.connectionId(), pass.begin, List.of(marker)), marker, listed);
        pass.reconciled += deleted;
        pass.run.update(builder -> builder.setReconciled(builder.getReconciled() + deleted));
        return true;
    }

    /** True when a pass that reconciles these markers reconciles this one. */
    private static boolean reconciles(Reconciling reconciling, ScopeCompleted marker) {
        return marker.getReswept() || switch (reconciling) {
            case EVERY_MARKER -> true;
            case FULL_SWEEP_MARKERS -> marker.hasFullSweepAt();
            case RESWEPT_SCOPES_ONLY -> false;
        };
    }

    /**
     * Merges entries of a pass into the stored checkpoint and keeps them as
     * stored with the pass and the run; one the merge removed, as sent.
     *
     * @return false when a scope was left out
     */
    private boolean merge(Pass pass, Collection<ScopeCursor> cursors) {
        Map<EntityRef, ScopeCursor> merging = new LinkedHashMap<>();
        cursors.forEach(cursor -> merging.put(cursor.getScope(), cursor));
        PutCheckpointResponse put = ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder()
                .setBeginPosition(pass.begin).setCheckpoint(Checkpoint.newBuilder()
                        .setConnectionId(pass.source.connectionId()).setRunId(pass.passRunId())
                        .addAllCursors(merging.values())).build());
        List<EntityRef> skipped = put.getSkippedScopesList();
        for (ScopeCursor stored : put.getCheckpoint().getCursorsList()) {
            merging.computeIfPresent(stored.getScope(), (scope, sent) -> stored);
        }
        apply(pass.cursors, merging.values(), skipped);
        pass.run.update(builder -> {
            Map<EntityRef, ScopeCursor> merged = byScope(builder.getCursorsList());
            apply(merged, merging.values(), skipped);
            builder.clearCursors().addAllCursors(merged.values());
        });
        return skipped.isEmpty();
    }

    /** Replaces the cursors of the merged scopes and drops those of the scopes left out. */
    private static void apply(Map<EntityRef, ScopeCursor> held, Collection<ScopeCursor> merged,
            List<EntityRef> skipped) {
        merged.forEach(cursor -> held.put(cursor.getScope(), cursor));
        skipped.forEach(held::remove);
    }

    /** Cursors by scope, in order; the last one of a scope counts. */
    private static Map<EntityRef, ScopeCursor> byScope(List<ScopeCursor> cursors) {
        Map<EntityRef, ScopeCursor> byScope = new LinkedHashMap<>();
        cursors.forEach(cursor -> byScope.put(cursor.getScope(), cursor));
        return byScope;
    }

    private static Timestamp now() {
        Instant now = Instant.now();
        return Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
    }
}
