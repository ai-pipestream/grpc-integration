package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.BeginPassRequest;
import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityError;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ExtractEvent;
import ai.pipestream.integration.v1.GetCheckpointRequest;
import ai.pipestream.integration.v1.LedgerServiceGrpc;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.MarkAssetSeenRequest;
import ai.pipestream.integration.v1.PutCheckpointRequest;
import ai.pipestream.integration.v1.PutCheckpointResponse;
import ai.pipestream.integration.v1.ReconcileRequest;
import ai.pipestream.integration.v1.ReconcileScopeRequest;
import ai.pipestream.integration.v1.ScopeCompleted;
import ai.pipestream.integration.v1.ScopeCursor;
import ai.pipestream.integration.v1.WatchRunResponse;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The ledger steps of a pass, shared by Extract and watch runs: BeginPass,
 * recording each change, marking the row of an entity error seen,
 * reconciling what the pass listed in full and merging its cursors into the
 * checkpoint. Every frame is appended to the run's log; counts go to the run
 * and to the pass.
 */
final class PassSteps {

    /** One pass of a run: what its rows are recorded under and what it recorded so far. */
    static final class Pass {

        private final ActiveRun run;
        private final EntityRecorder.Source source;
        private final PostHooks.Trigger trigger;
        private final long begin;
        private final List<ScopeCompleted> markers = new ArrayList<>();
        private final Map<String, Long> counts = new LinkedHashMap<>();
        private int errors;

        private Pass(ActiveRun run, EntityRecorder.Source source, PostHooks.Trigger trigger, long begin) {
            this.run = run;
            this.source = source;
            this.trigger = trigger;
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
    }

    private final EntityRecorder recorder;
    private final PostHooks hooks;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledgerWrite;
    private final LedgerServiceGrpc.LedgerServiceBlockingStub ledger;
    private final RunLog log;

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
    }

    /**
     * Begins a pass on the ledger and sets the run's begin_position to it.
     *
     * @param run the run
     * @param source what the pass's changes are recorded under
     * @param trigger the action the POST hooks are told about
     * @return the pass
     */
    Pass begin(ActiveRun run, EntityRecorder.Source source, PostHooks.Trigger trigger) {
        long begin = ledgerWrite.beginPass(BeginPassRequest.newBuilder().setConnectionId(source.connectionId())
                .setRunId(source.runId()).build()).getPosition();
        run.update(builder -> builder.setBeginPosition(begin));
        return new Pass(run, source, trigger, begin);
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
     * Logs a scope marker and keeps it for the pass's reconcile.
     *
     * @param pass the pass
     * @param marker the marker
     */
    void marker(Pass pass, ScopeCompleted marker) {
        pass.markers.add(marker);
        frame(pass.run, ExtractEvent.newBuilder().setScopeCompleted(marker).build());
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
     * Reconciles the kinds each marker of the pass listed in full, when all
     * markers are to be reconciled or the scope was reswept.
     *
     * @param pass the pass
     * @param all true when every marker is reconciled
     * @return the rows marked deleted
     */
    int reconcile(Pass pass, boolean all) {
        String connectionId = pass.source.connectionId();
        int deleted = 0;
        for (ScopeCompleted marker : pass.markers) {
            if (marker.getEnumeratedKindsCount() == 0 || !(all || marker.getReswept())) {
                continue;
            }
            if (marker.hasScope()) {
                ReconcileScopeRequest.Builder scoped = ReconcileScopeRequest.newBuilder()
                        .setConnectionId(connectionId).setRunId(pass.passRunId())
                        .addAllKinds(marker.getEnumeratedKindsList()).setScope(marker.getScope())
                        .setBeginPosition(pass.begin);
                if (marker.hasStartedAt()) {
                    scoped.setObservedAt(marker.getStartedAt());
                }
                deleted += drain(ledgerWrite.reconcileScope(scoped.build()));
            } else {
                ReconcileRequest.Builder whole = ReconcileRequest.newBuilder().setConnectionId(connectionId)
                        .setRunId(pass.passRunId()).addAllKinds(marker.getEnumeratedKindsList())
                        .setBeginPosition(pass.begin);
                if (marker.hasStartedAt()) {
                    whole.setObservedAt(marker.getStartedAt());
                }
                deleted += drain(ledgerWrite.reconcile(whole.build()));
            }
        }
        return deleted;
    }

    /**
     * Merges the cursors a pass ended with into the stored checkpoint.
     *
     * @param pass the pass
     * @param cursors the cursors of its pass_completed
     * @return the checkpoint as stored, with the scopes left out
     */
    PutCheckpointResponse checkpoint(Pass pass, List<ScopeCursor> cursors) {
        return ledgerWrite.putCheckpoint(PutCheckpointRequest.newBuilder().setBeginPosition(pass.begin)
                .setCheckpoint(Checkpoint.newBuilder().setConnectionId(pass.source.connectionId())
                        .setRunId(pass.passRunId()).addAllCursors(cursors)).build());
    }

    private static int drain(Iterator<?> rows) {
        int count = 0;
        while (rows.hasNext()) {
            rows.next();
            count++;
        }
        return count;
    }
}
