package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Action;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.HookOutcome;
import ai.pipestream.integration.v1.ReconcileEntitiesRequest;
import ai.pipestream.integration.v1.ReconcileEntitiesResponse;
import ai.pipestream.integration.v1.ReconcileEntityScopeRequest;
import ai.pipestream.integration.v1.ReconcileEntityScopeResponse;
import ai.pipestream.integration.v1.RunKind;
import ai.pipestream.integration.v1.ScopeCompleted;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Runs {@code ReconcileEntities} and {@code ReconcileEntityScope}: it reads
 * the markers and the begin position kept for the pass the request names,
 * runs the PRE hooks on RECONCILE for the kinds those markers listed in full,
 * and reconciles them as the pass itself would ({@link MarkerReconciler}).
 */
final class Reconciles {

    /** A marker of the pass and the kinds to reconcile after it. */
    private record Sweep(RunStore.Marker marker, List<String> kinds) {
    }

    /** What one call did. */
    private record Reconciled(int deleted, List<HookOutcome> hooks) {
    }

    private final Connectors connectors;
    private final PreHooks hooks;
    private final RunStore runs;
    private final MarkerReconciler reconciler;

    /**
     * Creates the runner.
     *
     * @param connectors resolves the saved connections
     * @param hooks runs the PRE hooks
     * @param runs holds the passes and their markers
     * @param reconciler marks the rows deleted
     */
    Reconciles(Connectors connectors, PreHooks hooks, RunStore runs, MarkerReconciler reconciler) {
        this.connectors = connectors;
        this.hooks = hooks;
        this.runs = runs;
        this.reconciler = reconciler;
    }

    /**
     * Reconciles the rows of a connection that have no scope.
     *
     * @param request the connection, the pass and the kinds
     * @return the rows marked deleted and the hook outcomes
     * @throws StatusRuntimeException FAILED_PRECONDITION when the pass's
     *     connection-level sweep listed none of the kinds in full
     */
    ReconcileEntitiesResponse entities(ReconcileEntitiesRequest request) {
        Reconciled done = reconcile(request.getConnectionId(), request.getRunId(), Optional.empty(),
                request.getKindsList(), request);
        return ReconcileEntitiesResponse.newBuilder().setDeleted(done.deleted()).addAllHooks(done.hooks()).build();
    }

    /**
     * Reconciles the rows of one scope of a connection.
     *
     * @param request the connection, the pass, the kinds and the scope
     * @return the rows marked deleted and the hook outcomes
     * @throws StatusRuntimeException FAILED_PRECONDITION when the pass listed
     *     none of the kinds of the scope in full
     */
    ReconcileEntityScopeResponse scope(ReconcileEntityScopeRequest request) {
        EntityRef scope = request.getScope();
        if (scope.getKind().isEmpty() || scope.getNativeId().isEmpty()) {
            throw EntityErrors.invalid("scope with a kind and a native_id is required");
        }
        Reconciled done = reconcile(request.getConnectionId(), request.getRunId(), Optional.of(scope),
                request.getKindsList(), request);
        return ReconcileEntityScopeResponse.newBuilder().setDeleted(done.deleted()).addAllHooks(done.hooks()).build();
    }

    private Reconciled reconcile(String connectionId, String passRunId, Optional<EntityRef> scope,
            List<String> asked, Message request) {
        Connectors.Resolved connection = connectors.saved(connectionId);
        scope.ifPresent(ref -> EntityGrpcService.sameConnection(ref, connection, "scope"));
        RunStore.Pass pass = pass(passRunId);
        if (!pass.connectionId().equals(connectionId)) {
            throw EntityErrors.invalid("run " + passRunId + " read connection " + pass.connectionId() + ", not "
                    + connectionId);
        }
        List<Sweep> sweeps = sweeps(connection, pass, scope.map(ref -> ref.toBuilder()
                .setConnectionId(connectionId).build()), asked);
        Set<String> kinds = new LinkedHashSet<>();
        sweeps.forEach(sweep -> kinds.addAll(sweep.kinds()));
        if (kinds.isEmpty()) {
            throw Status.FAILED_PRECONDITION.withDescription("run " + passRunId + " listed "
                    + (asked.isEmpty() ? "no kind" : "none of the kinds " + String.join(", ", asked)) + " of "
                    + scope.map(ref -> ref.getKind() + " " + ref.getNativeId()).orElse("the connection level")
                    + " in full").asRuntimeException();
        }
        List<HookOutcome> outcomes = new ArrayList<>();
        hooks.run(new PreHooks.Call(Action.ACTION_RECONCILE, connection.connectorId(), connectionId, kinds, "",
                request), outcomes::add);
        int deleted = 0;
        for (Sweep sweep : sweeps) {
            deleted += reconciler.reconcile(connection.registration(), connectionId, passRunId, sweep.marker(),
                    sweep.kinds());
        }
        return new Reconciled(deleted, outcomes);
    }

    /** The pass's markers of the scope (the connection-level ones when empty) that listed an asked kind in full. */
    private static List<Sweep> sweeps(Connectors.Resolved connection, RunStore.Pass pass, Optional<EntityRef> scope,
            List<String> asked) {
        List<Sweep> sweeps = new ArrayList<>();
        for (RunStore.Marker swept : pass.markers()) {
            ScopeCompleted marker = swept.completed();
            Optional<EntityRef> of = marker.hasScope() ? Optional.of(marker.getScope()) : Optional.empty();
            if (of.equals(scope)) {
                List<String> kinds = MarkerReconciler.listed(connection.registration(), marker).stream()
                        .filter(kind -> asked.isEmpty() || asked.contains(kind)).toList();
                if (!kinds.isEmpty()) {
                    sweeps.add(new Sweep(swept, kinds));
                }
            }
        }
        return sweeps;
    }

    private RunStore.Pass pass(String passRunId) {
        if (passRunId.isEmpty()) {
            throw EntityErrors.invalid("run_id is required");
        }
        return runs.pass(passRunId).orElseThrow(() -> noPass(passRunId));
    }

    /** Why no pass is kept under an id. */
    private StatusRuntimeException noPass(String runId) {
        return runs.get(runId).map(run -> run.getKind() == RunKind.RUN_KIND_WATCH
                ? EntityErrors.invalid("run " + runId
                        + " is a watch run: name one of its passes (PassRecorded.pass_run_id)")
                : Status.FAILED_PRECONDITION.withDescription("run " + runId + " has begun no pass")
                        .asRuntimeException())
                .orElseGet(() -> EntityErrors.notFound("run " + runId));
    }
}
