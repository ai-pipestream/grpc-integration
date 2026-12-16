package ai.pipestream.integration.entity;

import ai.pipestream.integration.catalog.Catalog;
import ai.pipestream.integration.v1.Connection;
import ai.pipestream.integration.v1.ConnectionContext;
import ai.pipestream.integration.v1.ConnectorRegistration;
import ai.pipestream.integration.v1.ConnectorServiceGrpc;
import ai.pipestream.integration.v1.GetConnectionRequest;
import io.grpc.ManagedChannel;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Resolves what a call to a connector needs: the connection row, the
 * connector's registration and the connection's settings and secrets,
 * and keeps one channel per endpoint the connectors and hooks are reached at.
 */
final class Connectors implements AutoCloseable {

    /**
     * A saved connection, resolved for one call.
     *
     * @param connection the catalog row, secrets cleared
     * @param registration the connector it belongs to
     * @param context its settings and secrets, for the connector alone
     * @param channel the channel to the connector's endpoint
     */
    record Resolved(Connection connection, ConnectorRegistration registration, ConnectionContext context,
            ManagedChannel channel) {

        /** A blocking stub on the connector's endpoint. */
        ConnectorServiceGrpc.ConnectorServiceBlockingStub connector() {
            return ConnectorServiceGrpc.newBlockingStub(channel);
        }

        /** The connector's id. */
        String connectorId() {
            return registration.getConnector().getConnectorId();
        }
    }

    private final Catalog catalog;
    private final Function<String, ManagedChannel> endpoints;
    private final Map<String, ManagedChannel> channels = new ConcurrentHashMap<>();

    /**
     * Creates the resolver.
     *
     * @param catalog the catalog the connections and registrations come from
     * @param endpoints gives a channel for a gRPC target
     */
    Connectors(Catalog catalog, Function<String, ManagedChannel> endpoints) {
        this.catalog = catalog;
        this.endpoints = endpoints;
    }

    /**
     * Resolves a saved connection.
     *
     * @param connectionId the connection
     * @return the row, its connector and its context
     * @throws io.grpc.StatusRuntimeException NOT_FOUND when the connection or its connector is not in the catalog
     */
    Resolved saved(String connectionId) {
        if (connectionId.isEmpty()) {
            throw EntityErrors.invalid("connection_id is required");
        }
        Connection connection = catalog.getConnection(GetConnectionRequest.newBuilder()
                .setConnectionId(connectionId).build()).getConnection();
        ConnectorRegistration registration = registration(connection.getConnectorId());
        return new Resolved(connection, registration, catalog.context(connectionId), channel(registration.getEndpoint()));
    }

    /**
     * The registration of a connector.
     *
     * @param connectorId the connector
     * @return its registration
     * @throws io.grpc.StatusRuntimeException NOT_FOUND when no connector of that id is registered
     */
    ConnectorRegistration registration(String connectorId) {
        return catalog.listConnectors().getConnectorsList().stream()
                .filter(registration -> registration.getConnector().getConnectorId().equals(connectorId))
                .findFirst()
                .orElseThrow(() -> EntityErrors.notFound("connector " + connectorId));
    }

    /**
     * A stub on a connector's endpoint.
     *
     * @param registration the connector
     * @return the stub
     */
    ConnectorServiceGrpc.ConnectorServiceBlockingStub connector(ConnectorRegistration registration) {
        return ConnectorServiceGrpc.newBlockingStub(channel(registration.getEndpoint()));
    }

    /**
     * The channel to an endpoint, made on its first use.
     *
     * @param endpoint a gRPC target
     * @return the channel
     */
    ManagedChannel channel(String endpoint) {
        return channels.computeIfAbsent(endpoint, endpoints);
    }

    /** Shuts every channel down. */
    @Override
    public void close() {
        for (ManagedChannel channel : channels.values()) {
            channel.shutdown();
        }
        for (ManagedChannel channel : channels.values()) {
            try {
                if (!channel.awaitTermination(5, TimeUnit.SECONDS)) {
                    channel.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                channel.shutdownNow();
            }
        }
        channels.clear();
    }
}
