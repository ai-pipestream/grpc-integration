package ai.pipestream.okf;

import ai.pipestream.integration.v1.Entity;
import java.util.Optional;

/**
 * Maps one connector's entities onto OKF catalog entries. Connectors
 * register an implementation with {@link java.util.ServiceLoader}; the OKF
 * sink writes one bundle per connection from the entries of the entities
 * delivered to it.
 */
public interface OkfEntityMapper {

    /**
     * The connector whose entities this maps ({@code EntityRef.connector_id}).
     *
     * @return the connector id, for example {@code confluence}
     */
    String connectorId();

    /**
     * Maps a live entity.
     *
     * @param entity an entity of {@link #connectorId()}, payload included
     * @return its entry, or empty for a kind the bundle leaves out
     */
    Optional<CatalogEntry> entry(Entity entity);

    /**
     * Bundle title.
     *
     * @return the title
     */
    String title();

    /**
     * Bundle description.
     *
     * @return the description
     */
    String description();

    /**
     * Actor recorded as the bundle's generator (see {@link OkfActor}).
     *
     * @return the actor
     */
    String actor();

    /**
     * Software identifier recorded on the bundle.
     *
     * @return the producer id, for example {@code grpc-confluence/okf-producer}
     */
    String software();
}
