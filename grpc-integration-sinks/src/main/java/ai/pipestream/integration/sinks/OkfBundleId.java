package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.EntityRef;

/**
 * A bundle: one connection's entities delivered to one binding.
 *
 * @param bindingId the binding
 * @param connectorId the connector
 * @param connectionId the connection
 */
record OkfBundleId(String bindingId, String connectorId, String connectionId) {

    /**
     * The bundle an entity is written to.
     *
     * @param bindingId the binding it is delivered to
     * @param ref the entity
     * @return its bundle
     */
    static OkfBundleId of(String bindingId, EntityRef ref) {
        return new OkfBundleId(bindingId, ref.getConnectorId(), ref.getConnectionId());
    }

    @Override
    public String toString() {
        return connectorId + ':' + connectionId + " of binding " + bindingId;
    }
}
