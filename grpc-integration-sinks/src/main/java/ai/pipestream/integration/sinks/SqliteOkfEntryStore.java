package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.v1.OkfEntry;
import com.google.protobuf.InvalidProtocolBufferException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** {@link OkfEntryStore} in a SQLite database. */
final class SqliteOkfEntryStore implements OkfEntryStore {

    private final Connection db;

    private SqliteOkfEntryStore(Connection db) {
        this.db = db;
    }

    /**
     * Opens the database and creates the table it lacks.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static SqliteOkfEntryStore open(String jdbcUrl) throws SQLException {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        Connection db = DriverManager.getConnection(jdbcUrl);
        try {
            try (Statement statement = db.createStatement()) {
                statement.execute("PRAGMA journal_mode=WAL");
                statement.execute("PRAGMA synchronous=FULL");
                statement.execute("PRAGMA busy_timeout=5000");
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS okf_entries (
                          binding_id TEXT NOT NULL,
                          asset_id TEXT NOT NULL,
                          connector_id TEXT NOT NULL,
                          connection_id TEXT NOT NULL,
                          entry BLOB NOT NULL,
                          PRIMARY KEY (binding_id, asset_id)
                        )
                        """);
                statement.execute("""
                        CREATE INDEX IF NOT EXISTS okf_entries_by_connection
                          ON okf_entries (binding_id, connector_id, connection_id, asset_id)
                        """);
            }
            return new SqliteOkfEntryStore(db);
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    @Override
    public synchronized void put(String bindingId, EntityRef ref, OkfEntry entry) {
        try (PreparedStatement statement = db.prepareStatement("""
                INSERT INTO okf_entries (binding_id, asset_id, connector_id, connection_id, entry)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (binding_id, asset_id) DO UPDATE SET entry = excluded.entry
                """)) {
            statement.setString(1, bindingId);
            statement.setString(2, SinkRecords.assetId(ref));
            statement.setString(3, ref.getConnectorId());
            statement.setString(4, ref.getConnectionId());
            statement.setBytes(5, entry.toByteArray());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("keep an entry", e);
        }
    }

    @Override
    public synchronized Optional<OkfEntry> get(String bindingId, EntityRef ref) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT entry FROM okf_entries WHERE binding_id = ? AND asset_id = ?")) {
            statement.setString(1, bindingId);
            statement.setString(2, SinkRecords.assetId(ref));
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(OkfEntry.parseFrom(result.getBytes(1))) : Optional.empty();
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read an entry", e);
        }
    }

    @Override
    public synchronized List<OkfEntry> connection(String bindingId, String connectorId, String connectionId) {
        List<OkfEntry> found = new ArrayList<>();
        try (PreparedStatement statement = db.prepareStatement("""
                SELECT entry FROM okf_entries
                WHERE binding_id = ? AND connector_id = ? AND connection_id = ? ORDER BY asset_id
                """)) {
            statement.setString(1, bindingId);
            statement.setString(2, connectorId);
            statement.setString(3, connectionId);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    found.add(OkfEntry.parseFrom(result.getBytes(1)));
                }
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a connection's entries", e);
        }
        return found;
    }

    @Override
    public synchronized void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw failed("close the database", e);
        }
    }

    private static IllegalStateException failed(String what, Exception e) {
        return new IllegalStateException("the OKF sink could not " + what + ": " + e.getMessage(), e);
    }
}
