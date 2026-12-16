package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.LedgerWriteServiceGrpc;
import ai.pipestream.integration.v1.RefreshAccessRequest;
import ai.pipestream.integration.v1.RefreshAccessResponse;
import ai.pipestream.integration.v1.SinkBinding;
import java.util.List;

/**
 * Refreshes the stale access of every row of a connection that a sink
 * binding with resolve_access delivers (LedgerWriteService.RefreshAccess
 * without a control), so the refreshed rows are due for such bindings.
 */
final class AccessRefresh {

    private final Catalog catalog;
    private final LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger;

    /**
     * Creates the refresher.
     *
     * @param catalog where the bindings are kept
     * @param ledger refreshes the rows
     */
    AccessRefresh(Catalog catalog, LedgerWriteServiceGrpc.LedgerWriteServiceBlockingStub ledger) {
        this.catalog = catalog;
        this.ledger = ledger;
    }

    /**
     * Refreshes one connection when a binding with resolve_access delivers it.
     *
     * @param connectionId the connection
     */
    void connection(String connectionId) {
        List<SinkBinding> bindings = SinkBindings.all(catalog);
        if (resolved(connectionId, bindings)) {
            refresh(connectionId);
        }
    }

    /** Refreshes every connection a binding with resolve_access delivers. */
    void everyConnection() {
        List<SinkBinding> bindings = SinkBindings.all(catalog);
        if (bindings.stream().noneMatch(SinkBinding::getResolveAccess)) {
            return;
        }
        for (String connectionId : SinkBindings.connections(catalog)) {
            if (resolved(connectionId, bindings)) {
                refresh(connectionId);
            }
        }
    }

    private static boolean resolved(String connectionId, List<SinkBinding> bindings) {
        return bindings.stream().anyMatch(binding -> binding.getResolveAccess()
                && SinkBindings.delivers(binding, connectionId, bindings));
    }

    private void refresh(String connectionId) {
        RefreshAccessResponse page;
        do {
            page = ledger.refreshAccess(RefreshAccessRequest.newBuilder().setConnectionId(connectionId).build());
        } while (page.getMore() && page.getAssetsCount() > 0);
    }
}
