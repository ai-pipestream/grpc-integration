package ai.pipestream.integration.entity;

import ai.pipestream.integration.v1.Entity;
import com.google.protobuf.InvalidProtocolBufferException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.Optional;

/** A {@link PayloadStore} in one table of a SQLite database. */
final class SqlitePayloadStore implements PayloadStore {

    private final Connection db;

    private SqlitePayloadStore(Connection db) {
        this.db = db;
    }

    /**
     * Opens the database and creates the table it lacks.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static SqlitePayloadStore open(String jdbcUrl) throws SQLException {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        Connection db = DriverManager.getConnection(jdbcUrl);
        try {
            try (Statement statement = db.createStatement()) {
                statement.execute("PRAGMA journal_mode=WAL");
                statement.execute("PRAGMA synchronous=FULL");
                statement.execute("PRAGMA busy_timeout=5000");
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS payloads (
                          asset_id TEXT PRIMARY KEY,
                          entity BLOB NOT NULL
                        )
                        """);
            }
            return new SqlitePayloadStore(db);
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    @Override
    public synchronized void put(String assetId, Entity entity) {
        try (PreparedStatement statement = db.prepareStatement("""
                INSERT INTO payloads (asset_id, entity) VALUES (?, ?)
                ON CONFLICT (asset_id) DO UPDATE SET entity = excluded.entity
                """)) {
            statement.setString(1, assetId);
            statement.setBytes(2, entity.toByteArray());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("write an envelope", e);
        }
    }

    @Override
    public synchronized Optional<Entity> get(String assetId) {
        try (PreparedStatement statement = db.prepareStatement("SELECT entity FROM payloads WHERE asset_id = ?")) {
            statement.setString(1, assetId);
            try (ResultSet rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(Entity.parseFrom(rows.getBytes(1))) : Optional.empty();
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read an envelope", e);
        }
    }

    @Override
    public synchronized void remove(String assetId) {
        try (PreparedStatement statement = db.prepareStatement("DELETE FROM payloads WHERE asset_id = ?")) {
            statement.setString(1, assetId);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("remove an envelope", e);
        }
    }

    @Override
    public synchronized void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw failed("close", e);
        }
    }

    private static IllegalStateException failed(String what, Exception cause) {
        return new IllegalStateException("the payload store could not " + what, cause);
    }
}
