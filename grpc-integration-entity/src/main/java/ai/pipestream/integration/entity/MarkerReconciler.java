package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.EntityKind;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.ReconcileRequest;
import ai.pipestream.integration.v1.ReconcileScopeRequest;
import ai.pipestream.integration.v1.ScopeCompleted;
import java.util.List;

/**
 * Reconciles on the ledger what one scope marker of a pass listed in full,
 * for a pass that ended and for a reconcile a caller asks for. The rows a
 * deleted access control guarded get their access refreshed. The deletes
 * reach the bound sinks from the ledger, and no POST hook runs on them.
 */
final class MarkerReconciler {

    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger;
    private final EntityRecorder recorder;

    /**
     * Creates the reconciler.
     *
     * @param ledger marks the rows deleted
     * @param recorder refreshes the access of the rows a deleted access control guarded
     */
    MarkerReconciler(LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger, EntityRecorder recorder) {
        this.ledger = ledger;
        this.recorder = recorder;
    }

    /**
     * The kinds a marker listed in full: scoped kinds of a scope marker, the
     * others of the connection-level marker. A kind on the wrong marker, or
     * one the connector does not declare, is left out.
     *
     * @param registration the connector that sent the marker
     * @param marker the marker
     * @return the kinds, in the marker's order
     */
    static List<String> listed(ConnectorRegistration registration, ScopeCompleted marker) {
        List<String> fitting = registration.getConnector().getKindsList().stream()
                .filter(kind -> kind.getScoped() == marker.hasScope()).map(EntityKind::getKind).toList();
        return marker.getEnumeratedKindsList().stream().filter(fitting::contains).distinct().toList();
    }

    /**
     * Marks deleted the rows of a marker's scope (of no scope, for the
     * connection-level marker) that no run has seen since the pass began.
     *
     * @param registration the connector that sent the marker
     * @param pass the pass the marker belongs to; its id is recorded on the rows
     * @param marker the marker
     * @param kinds the kinds to reconcile, of those the marker {@link #listed}
     * @return the rows marked deleted, cascades included
     */
    int reconcile(ConnectorRegistration registration, RunStore.Pass pass, ScopeCompleted marker,
            List<String> kinds) {
        return recorder.deleting(registration, deleted -> {
            reconcile(pass, marker, kinds, deleted);
            return deleted.size();
        });
    }

    private void reconcile(RunStore.Pass pass, ScopeCompleted marker, List<String> kinds, List<EntityRef> deleted) {
        if (marker.hasScope()) {
            ReconcileScopeRequest.Builder scoped = ReconcileScopeRequest.newBuilder()
                    .setConnectionId(pass.connectionId()).setRunId(pass.passRunId()).addAllKinds(kinds)
                    .setScope(marker.getScope()).setBeginPosition(pass.beginPosition());
            if (marker.hasStartedAt()) {
                scoped.setObservedAt(marker.getStartedAt());
            }
            ledger.reconcileScope(scoped.build()).forEachRemaining(row -> deleted.add(row.getAsset().getRef()));
        } else {
            ReconcileRequest.Builder whole = ReconcileRequest.newBuilder()
                    .setConnectionId(pass.connectionId()).setRunId(pass.passRunId()).addAllKinds(kinds)
                    .setBeginPosition(pass.beginPosition());
            if (marker.hasStartedAt()) {
                whole.setObservedAt(marker.getStartedAt());
            }
            ledger.reconcile(whole.build()).forEachRemaining(row -> deleted.add(row.getAsset().getRef()));
        }
    }
}
