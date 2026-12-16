package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Entity;
import java.sql.SQLException;
import java.util.Optional;

/**
 * The core's payload store: the current recorded envelope of every row the
 * core recorded, payload included, by asset id. Kept in memory, or in SQLite
 * so that it outlives the process.
 */
public interface PayloadStore extends AutoCloseable {

    /**
     * Opens a store.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}, or empty for a store in memory
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static PayloadStore open(String jdbcUrl) throws SQLException {
        return jdbcUrl.isEmpty() ? new MemoryPayloadStore() : SqlitePayloadStore.open(jdbcUrl);
    }

    /**
     * Stores the envelope of a row, replacing the one stored.
     *
     * @param assetId the row
     * @param entity the envelope as recorded
     */
    void put(String assetId, Entity entity);

    /**
     * Reads the envelope of a row.
     *
     * @param assetId the row
     * @return the envelope, or empty when none is stored
     */
    Optional<Entity> get(String assetId);

    /**
     * Removes the envelope of a row.
     *
     * @param assetId the row
     */
    void remove(String assetId);

    @Override
    void close();
}
