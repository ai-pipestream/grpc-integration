package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.v1.OkfEntry;
import java.util.List;
import java.util.Optional;

/**
 * The latest OKF entry of each entity delivered to an OKF binding: what the
 * OKF sink writes its bundles from.
 */
interface OkfEntryStore extends AutoCloseable {

    /**
     * Keeps an entry as the latest of its entity for the binding.
     *
     * @param bindingId the binding
     * @param ref the entity
     * @param entry the entry
     */
    void put(String bindingId, EntityRef ref, OkfEntry entry);

    /**
     * The entry kept for an entity.
     *
     * @param bindingId the binding
     * @param ref the entity
     * @return the entry, or empty when none is kept
     */
    Optional<OkfEntry> get(String bindingId, EntityRef ref);

    /**
     * The entries of a connection's entities for the binding.
     *
     * @param bindingId the binding
     * @param connectorId the connector
     * @param connectionId the connection
     * @return the entries, in asset id order
     */
    List<OkfEntry> connection(String bindingId, String connectorId, String connectionId);

    @Override
    void close();
}
