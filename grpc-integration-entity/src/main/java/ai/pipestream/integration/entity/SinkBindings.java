package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ListConnectionsRequest;
import ai.pipestream.integration.v1.ListConnectionsResponse;
import ai.pipestream.integration.v1.ListSinkBindingsRequest;
import ai.pipestream.integration.v1.ListSinkBindingsResponse;
import ai.pipestream.integration.v1.SinkBinding;
import java.util.ArrayList;
import java.util.List;

/** Reads the sink bindings and connections of the catalog, and which connections each binding delivers. */
final class SinkBindings {

    private SinkBindings() {
    }

    /**
     * Every binding, defaults included.
     *
     * @param catalog the catalog
     * @return the bindings in binding_id order
     */
    static List<SinkBinding> all(Catalog catalog) {
        List<SinkBinding> bindings = new ArrayList<>();
        String token = "";
        do {
            ListSinkBindingsResponse page = catalog.listSinkBindings(ListSinkBindingsRequest.newBuilder()
                    .setPageToken(token).build());
            bindings.addAll(page.getBindingsList());
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return bindings;
    }

    /**
     * Every saved connection of a connector.
     *
     * @param catalog the catalog
     * @param connectorId the connector; empty for every one
     * @return the connection ids in order
     */
    static List<String> connections(Catalog catalog, String connectorId) {
        List<String> connections = new ArrayList<>();
        String token = "";
        do {
            ListConnectionsResponse page = catalog.listConnections(ListConnectionsRequest.newBuilder()
                    .setConnectorId(connectorId).setPageToken(token).build());
            page.getConnectionsList().stream().map(Connection::getConnectionId).forEach(connections::add);
            token = page.getNextPageToken();
        } while (!token.isEmpty());
        return connections;
    }

    /**
     * True when a binding delivers the rows of a connection: it was made for
     * that connection, or it is a default and the connection has no binding
     * of the same sink.
     *
     * @param binding the binding
     * @param connectionId the connection
     * @param bindings every binding
     * @return whether the binding delivers the connection's rows
     */
    static boolean delivers(SinkBinding binding, String connectionId, List<SinkBinding> bindings) {
        if (!binding.getConnectionId().isEmpty()) {
            return binding.getConnectionId().equals(connectionId);
        }
        return bindings.stream().noneMatch(other -> other.getSinkId().equals(binding.getSinkId())
                && other.getConnectionId().equals(connectionId));
    }
}
