package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.ChangeOperation;
import java.util.List;

/**
 * The latest change of each entity delivered to an OKF binding: what the
 * OKF sink writes its bundles from. A DELETE is kept with the entity of
 * the change it follows, so the bundle can show what was deleted.
 */
interface OkfChanges extends AutoCloseable {

    /**
     * Keeps a change as the latest of its entity for the binding.
     *
     * @param bindingId the binding
     * @param change the change, entity ref set
     */
    void put(String bindingId, Change change);

    /**
     * The latest changes of a connection's entities for the binding.
     *
     * @param bindingId the binding
     * @param connectorId the connector
     * @param connectionId the connection
     * @return the changes, in asset id order
     */
    List<Change> connection(String bindingId, String connectorId, String connectionId);

    @Override
    void close();

    /**
     * The change to keep: a DELETE carries the entity of the change it follows.
     *
     * @param previous the change kept before, or {@code null}
     * @param change the delivered change
     * @return the change to keep
     */
    static Change kept(Change previous, Change change) {
        if (previous == null || change.getOperation() != ChangeOperation.CHANGE_OPERATION_DELETE
                || change.getEntity().hasPayload()) {
            return change;
        }
        return change.toBuilder().setEntity(previous.getEntity()).build();
    }
}
