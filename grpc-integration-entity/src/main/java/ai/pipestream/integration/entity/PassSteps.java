package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.GetCheckpointResponse;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.PassCompleted;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.PutCheckpointResponse;
import ai.pipestream.integration.v1.PutSweepProgressRequest;
import ai.pipestream.integration.v1.Run;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.ScopeProgress;
import ai.pipestream.integration.v1.WatchRunResponse;
import com.google.protobuf.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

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
 * an empty one of the pass_completed removes the scope's entry. The progress
 * of a sweep is stored in its scope's entry, with the position of the pass
 * the sweep began in, until an entry of the scope is merged or its marker
 * came. A sweep a stream goes on with keeps that position: its marker is
 * reconciled and merged with it. Every frame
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
        private final Reconciling reconciling;
        private final long begin;
        /** Where the sweeps the pass goes on with began, by scope. */
        private final Map<EntityRef, Long> resumed = new HashMap<>();
        private final Map<String, Long> counts = new LinkedHashMap<>();
        private long merged;
        private int errors;
        private int reconciled;

        private Pass(ActiveRun run, EntityRecorder.Source source, Reconciling reconciling,
                long begin) {
            this.run = run;
            this.source = source;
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
         * Tells the pass, the first of its stream, which sweeps it goes on with.
         *
         * @param since the entries the stream was sent; those with a sweep_cursor count
         */
        void goesOn(List<ScopeCursor> since) {
            for (ScopeCursor entry : since) {
                if (!entry.getSweepCursor().isEmpty()) {
                    resumed.put(entry.getScope(), entry.getSweepBeginPosition());
                }
            }
        }

        /** The position of the pass the scope's sweep began in. */
        private long begin(EntityRef scope) {
            return resumed.getOrDefault(scope, begin);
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
         * Checkpoint entries the pass merged so far, counted once per merge.
         *
         * @return the count
         */
        long merged() {
            return merged;
        }
    }

    private final EntityRecorder recorder;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final RunLog log;
    private final MarkerReconciler reconciler;

    /**
     * Creates the steps.
     *
     * @param recorder records the changes
     * @param ledgerWrite begins passes, marks rows seen, reconciles and stores checkpoints
     * @param ledger reads the checkpoint
     * @param log the store and log of the runs
     */
    PassSteps(EntityRecorder recorder, LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite,
            LedgerServiceGrpc.LedgerServiceBlockingStub ledger, RunLog log) {
        this.recorder = recorder;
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
     * @param reconciling which markers of the pass are reconciled
     * @return the pass
     */
    Pass begin(ActiveRun run, EntityRecorder.Source source, Reconciling reconciling) {
        long begin = ledgerWrite.beginPass(BeginPassRequest.newBuilder().setConnectionId(source.connectionId())
                .setRunId(source.runId()).build()).getPosition();
        log.store().beginPass(source.runId(), run.runId(), source.connectionId(), begin);
        run.update(builder -> builder.setBeginPosition(begin));
        return new Pass(run, source, reconciling, begin);
    }

    /**
     * The checkpoint entries a run that has recorded no whole pass opens its
     * connector stream from: those its start asked for, or with
     * {@code resume} the stored entries of the scopes it names, and, for
     * each scope the run has merged an entry of, what the checkpoint holds
     * now, which is nothing once the scope's row was deleted or the
     * connector started the scope over. A scope whose sweep progress the run
     * stored goes on with that sweep. A {@code sweep_cursor} of the request
     * counts only while the checkpoint holds it for its scope.
     *
     * @param run the run
     * @param scopes the scopes of its request; empty for the whole connection
     * @param asked the cursors of its request, which override {@code resume}
     * @param resume whether the request starts from the stored checkpoint
     * @return the entries; empty = in full
     */
    List<ScopeCursor> since(Run run, List<EntityRef> scopes, List<ScopeCursor> asked, boolean resume) {
        if (asked.isEmpty() && resume) {
            return stored(run.getConnectionId(), scopes);
        }
        Set<EntityRef> merged = log.store().mergedScopes(run.getRunId());
        Set<EntityRef> sweeping = log.store().sweepingScopes(run.getRunId());
        if (merged.isEmpty() && sweeping.isEmpty()
                && asked.stream().allMatch(cursor -> cursor.getSweepCursor().isEmpty())) {
            return asked;
        }
        Map<EntityRef, ScopeCursor> since = byScope(asked);
        Map<EntityRef, ScopeCursor> now = byScope(stored(run.getConnectionId(), scopes));
        since.replaceAll((scope, cursor) -> goingOn(cursor, now.get(scope), cursor.getSweepCursor()));
        for (EntityRef scope : sweeping) {
            ScopeCursor held = now.get(scope);
            if (held != null && !held.getSweepCursor().isEmpty()) {
                since.put(scope, goingOn(since.getOrDefault(scope, ScopeCursor.newBuilder().setScope(scope).build()),
                        held, held.getSweepCursor()));
            }
        }
        for (EntityRef scope : merged) {
            ScopeCursor held = now.get(scope);
            if (held == null) {
                since.remove(scope);
            } else {
                since.put(scope, held);
            }
        }
        return List.copyOf(since.values());
    }

    /** An entry with the stored progress of its scope's sweep when that is the one named, and with none otherwise. */
    private static ScopeCursor goingOn(ScopeCursor cursor, ScopeCursor held, String sweepCursor) {
        ScopeCursor.Builder entry = cursor.toBuilder().clearSweepCursor().clearSweepBeginPosition();
        if (held != null && !sweepCursor.isEmpty() && held.getSweepCursor().equals(sweepCursor)) {
            entry.setSweepCursor(sweepCursor).setSweepBeginPosition(held.getSweepBeginPosition());
        }
        return entry.build();
    }

    /**
     * The entries an Extract stream is sent, of those a run opens from: all
     * but the ones that only date their scope's full sweep.
     *
     * @param since the entries the run opens from
     * @return the entries with a cursor or a sweep_cursor, and those with no time
     */
    static List<ScopeCursor> withoutTimesAlone(List<ScopeCursor> since) {
        return since.stream().filter(cursor -> !cursor.getCursor().isEmpty() || !cursor.getSweepCursor().isEmpty()
                || !cursor.hasFullSweepAt()).toList();
    }

    /**
     * The stored checkpoint entries of a connection for the scopes a run
     * names, as {@code GetCheckpointRequest.scopes} selects them. An entry
     * with an empty cursor only dates the full sweep of its scope.
     *
     * @param connectionId the connection
     * @param scopes the scopes; empty for every entry
     * @return the entries
     */
    List<ScopeCursor> stored(String connectionId, List<EntityRef> scopes) {
        List<ScopeCursor> stored = new ArrayList<>();
        GetCheckpointRequest.Builder request = GetCheckpointRequest.newBuilder().setConnectionId(connectionId)
                .addAllScopes(scopes);
        do {
            GetCheckpointResponse page = ledger.getCheckpoint(request.build());
            stored.addAll(page.getCheckpoint().getCursorsList());
            request.setPageToken(page.getNextPageToken());
        } while (!request.getPageToken().isEmpty());
        return stored;
    }

    /**
     * Records a change and logs what was recorded; a refused entity is
     * handled as an entity error.
     *
     * @param pass the pass
     * @param change the change as the connector sent it
     */
    void record(Pass pass, Change change) {
        List<EntityRecorder.Recorded> recorded;
        try {
            recorded = recorder.record(pass.source, change);
        } catch (EntityRecorder.RefusedEntity e) {
            entityError(pass, e.error());
            return;
        }
        for (EntityRecorder.Recorded one : recorded) {
            String kind = one.change().getEntity().getRef().getKind();
            pass.counts.merge(kind, 1L, Long::sum);
            pass.run.update(builder -> builder.putEntityCounts(kind, builder.getEntityCountsOrDefault(kind, 0) + 1));
            frame(pass.run, ExtractEvent.newBuilder().setChange(one.change()).build());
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
     * merges nothing. The sweep progress stored for the scope is removed.
     *
     * @param pass the pass, whose changes before the marker are recorded
     * @param marker the marker
     * @return false when the merge left the scope out, because its row was deleted since the pass began
     */
    boolean marker(Pass pass, ScopeCompleted marker) {
        RunStore.Marker swept = new RunStore.Marker(marker, pass.begin(marker.getScope()));
        log.store().addMarker(pass.passRunId(), swept);
        frame(pass.run, ExtractEvent.newBuilder().setScopeCompleted(marker).build());
        ScopeCursor.Builder entry = ScopeCursor.newBuilder().setCursor(marker.getCursor());
        if (marker.hasScope()) {
            entry.setScope(marker.getScope());
        }
        if (reconcile(pass, swept)) {
            if (marker.hasFullSweepAt()) {
                entry.setFullSweepAt(marker.getFullSweepAt());
            } else if (marker.getReswept()) {
                entry.setFullSweepAt(marker.hasCompletedAt() ? marker.getCompletedAt() : now());
            }
        }
        boolean whole = true;
        if (marker.getCursor().isEmpty() && !entry.hasFullSweepAt()) {
            putProgress(pass, marker.hasScope(), marker.getScope(), "");
        } else {
            whole = merge(pass, List.of(entry.build()), swept.beginPosition());
        }
        log.store().put(pass.run.snapshot());
        return whole;
    }

    /**
     * Logs where a sweep stands and stores it in the checkpoint entry of its
     * scope. Until the run has recorded a whole pass the scope is kept with
     * it.
     *
     * @param pass the pass, whose changes before the frame are recorded
     * @param progress the frame
     * @return false when it was left out, because the scope's row was deleted since the sweep began
     */
    boolean progress(Pass pass, ScopeProgress progress) {
        frame(pass.run, ExtractEvent.newBuilder().setScopeProgress(progress).build());
        if (pass.run.snapshot().getPasses() == 0) {
            log.store().addSweepingScope(pass.run.runId(), progress.getScope());
        }
        return putProgress(pass, progress.hasScope(), progress.getScope(), progress.getCursor());
    }

    private boolean putProgress(Pass pass, boolean scoped, EntityRef scope, String cursor) {
        PutSweepProgressRequest.Builder progress = PutSweepProgressRequest.newBuilder()
                .setConnectionId(pass.source.connectionId()).setRunId(pass.passRunId()).setCursor(cursor)
                .setBeginPosition(pass.begin(scope));
        if (scoped) {
            progress.setScope(scope);
        }
        return !ledgerWrite.putSweepProgress(progress.build()).getSkipped();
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
        Map<Long, List<ScopeCursor>> byBegin = new TreeMap<>();
        byBegin.put(pass.begin, new ArrayList<>());
        byScope(completed.getCursorsList()).forEach((scope, cursor) -> byBegin
                .computeIfAbsent(pass.begin(scope), begin -> new ArrayList<>())
                .add(cursor.toBuilder().clearFullSweepAt().build()));
        boolean whole = true;
        for (Map.Entry<Long, List<ScopeCursor>> cursors : byBegin.entrySet()) {
            whole &= merge(pass, cursors.getValue(), cursors.getKey());
        }
        return whole;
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
    private boolean reconcile(Pass pass, RunStore.Marker swept) {
        ScopeCompleted marker = swept.completed();
        if (!reconciles(pass.reconciling, marker)) {
            return false;
        }
        ConnectorRegistration registration = pass.source.registration();
        List<String> listed = MarkerReconciler.listed(registration, marker);
        if (listed.isEmpty()) {
            return true;
        }
        int deleted = reconciler.reconcile(registration, pass.source.connectionId(), pass.passRunId(), swept,
                listed);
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
     * Merges entries of a pass into the stored checkpoint and counts them.
     * Until the run has recorded a whole pass their scopes are kept with it.
     *
     * @param begin the position of the pass their sweeps began in
     * @return false when a scope was left out
     */
    private boolean merge(Pass pass, Collection<ScopeCursor> cursors, long begin) {
        PutCheckpointResponse put = ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder()
                .setBeginPosition(begin).setCheckpoint(Checkpoint.newBuilder()
                        .setConnectionId(pass.source.connectionId()).setRunId(pass.passRunId())
                        .addAllCursors(cursors)).build());
        if (pass.run.snapshot().getPasses() == 0) {
            log.store().addMergedScopes(pass.run.runId(), cursors.stream().map(ScopeCursor::getScope).toList());
        }
        int merged = cursors.size() - put.getSkippedScopesCount();
        pass.merged += merged;
        pass.run.update(builder -> builder.setMergedEntries(builder.getMergedEntries() + merged));
        return put.getSkippedScopesCount() == 0;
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
