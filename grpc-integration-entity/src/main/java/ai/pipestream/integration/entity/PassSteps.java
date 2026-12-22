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
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchRunResponse;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The ledger steps of a pass, shared by Extract and watch runs: BeginPass,
 * recording each change, marking the row of an entity error seen,
 * reconciling what the pass listed in full and merging its cursors into the
 * checkpoint, for a scope whose marker carries a cursor at the marker and for
 * the rest at the end of the pass. Every frame is appended to the run's log;
 * counts and merged cursors go to the run and to the pass. Where a pass began
 * and its scope markers are kept in the run store.
 */
final class PassSteps {

    /** Which markers of a pass are reconciled, besides those of reswept scopes. */
    enum Reconciling {
        /** Every marker. */
        EVERY_MARKER,
        /** Every marker when the pass turns out to be full, which its pass_completed tells. */
        MARKERS_OF_A_FULL_PASS,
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
        /** The markers that are reconciled, and their cursors merged, at the end of the pass. */
        private final List<ScopeCompleted> waiting = new ArrayList<>();
        /** The cursors merged so far, by scope. */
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
         * The cursors of the pass merged into the checkpoint so far, the last one of each scope.
         *
         * @return the cursors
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
     * The cursors a run that has recorded no whole pass opens its connector
     * stream from: those its start asked for and, for each scope the run has
     * merged a cursor of, what the checkpoint holds now, which is nothing
     * once the scope's row was deleted.
     *
     * @param run the run
     * @param scopes the scopes it covers; empty = every scope
     * @param asked the cursors of its request, which override {@code resume}
     * @param resume whether the request starts from the stored checkpoint
     * @return the cursors; empty = in full
     */
    List<ScopeCursor> since(Run run, List<EntityRef> scopes, List<ScopeCursor> asked, boolean resume) {
        List<ScopeCursor> start = asked.isEmpty() && resume ? stored(run.getConnectionId(), scopes) : asked;
        if (run.getCursorsCount() == 0) {
            return start;
        }
        Map<EntityRef, ScopeCursor> since = byScope(start);
        Map<EntityRef, ScopeCursor> stored = byScope(stored(run.getConnectionId(), List.of()));
        for (ScopeCursor merged : run.getCursorsList()) {
            ScopeCursor now = stored.get(merged.getScope());
            if (now == null) {
                since.remove(merged.getScope());
            } else {
                since.put(merged.getScope(), now);
            }
        }
        return List.copyOf(since.values());
    }

    /**
     * The stored cursors of a connection, those of the given scopes only when any are given.
     *
     * @param connectionId the connection
     * @param scopes the scopes asked for; empty = every scope
     * @return the cursors
     */
    List<ScopeCursor> stored(String connectionId, List<EntityRef> scopes) {
        List<ScopeCursor> stored = ledger.getCheckpoint(GetCheckpointRequest.newBuilder()
                .setConnectionId(connectionId).build()).getCheckpoint().getCursorsList();
        if (scopes.isEmpty()) {
            return stored;
        }
        return stored.stream().filter(cursor -> scopes.contains(cursor.getScope())).toList();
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
     * Logs a scope marker and keeps it under the pass's id. When the marker
     * carries a cursor, it is reconciled if the pass reconciles it, then its
     * cursor is merged into the checkpoint and the run is stored. A marker
     * with no cursor waits for {@link #complete}, and so does one whose
     * reconcile depends on the pass being full.
     *
     * @param pass the pass, whose changes before the marker are recorded
     * @param marker the marker
     * @return false when the merge left the scope out, because its row was deleted since the pass began
     */
    boolean marker(Pass pass, ScopeCompleted marker) {
        log.store().addMarker(pass.passRunId(), marker);
        frame(pass.run, ExtractEvent.newBuilder().setScopeCompleted(marker).build());
        if (marker.getCursor().isEmpty() || undecided(pass, marker)) {
            pass.waiting.add(marker);
            return true;
        }
        reconcile(pass, marker, pass.reconciling == Reconciling.EVERY_MARKER);
        boolean whole = merge(pass, List.of(cursor(marker)));
        log.store().put(pass.run.snapshot());
        return whole;
    }

    /** True when only the pass_completed tells whether the marker is reconciled. */
    private static boolean undecided(Pass pass, ScopeCompleted marker) {
        return pass.reconciling == Reconciling.MARKERS_OF_A_FULL_PASS && !marker.getReswept()
                && !MarkerReconciler.listed(pass.source.registration(), marker).isEmpty();
    }

    /**
     * Ends a pass: reconciles the markers that waited for its end, then
     * merges their cursors and those of its pass_completed into the
     * checkpoint; of two cursors of one scope the pass_completed's counts.
     *
     * @param pass the pass
     * @param completed its pass_completed
     * @return false when the merge left a scope out, because its row was deleted since the pass began
     */
    boolean complete(Pass pass, PassCompleted completed) {
        boolean every = pass.reconciling == Reconciling.EVERY_MARKER
                || pass.reconciling == Reconciling.MARKERS_OF_A_FULL_PASS && completed.getFull();
        List<ScopeCursor> cursors = new ArrayList<>();
        for (ScopeCompleted marker : pass.waiting) {
            reconcile(pass, marker, every);
            if (!marker.getCursor().isEmpty()) {
                cursors.add(cursor(marker));
            }
        }
        cursors.addAll(completed.getCursorsList());
        return merge(pass, byScope(cursors).values());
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

    /** Reconciles the kinds a marker listed in full when every marker is reconciled or its scope was reswept. */
    private void reconcile(Pass pass, ScopeCompleted marker, boolean every) {
        ConnectorRegistration registration = pass.source.registration();
        List<String> listed = MarkerReconciler.listed(registration, marker);
        if (listed.isEmpty() || !every && !marker.getReswept()) {
            return;
        }
        int deleted = reconciler.reconcile(registration, new RunStore.Pass(pass.passRunId(),
                pass.source.connectionId(), pass.begin, List.of(marker)), marker, listed);
        pass.reconciled += deleted;
        pass.run.update(builder -> builder.setReconciled(builder.getReconciled() + deleted));
    }

    /**
     * Merges cursors of a pass into the stored checkpoint and keeps those
     * stored with the pass and the run.
     *
     * @return false when a scope was left out
     */
    private boolean merge(Pass pass, Collection<ScopeCursor> cursors) {
        List<EntityRef> skipped = ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder()
                .setBeginPosition(pass.begin).setCheckpoint(Checkpoint.newBuilder()
                        .setConnectionId(pass.source.connectionId()).setRunId(pass.passRunId())
                        .addAllCursors(cursors)).build()).getSkippedScopesList();
        apply(pass.cursors, cursors, skipped);
        pass.run.update(builder -> {
            Map<EntityRef, ScopeCursor> merged = byScope(builder.getCursorsList());
            apply(merged, cursors, skipped);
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

    /** The cursor a marker carries, for its scope; connection-wide for the connection-level marker. */
    private static ScopeCursor cursor(ScopeCompleted marker) {
        ScopeCursor.Builder cursor = ScopeCursor.newBuilder().setCursor(marker.getCursor());
        if (marker.hasScope()) {
            cursor.setScope(marker.getScope());
        }
        return cursor.build();
    }
}
