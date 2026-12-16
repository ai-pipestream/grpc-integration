package ai.pipestream.integration.sinks;

import ai.pipestream.integration.v1.Change;
import ai.pipestream.integration.v1.EntityRef;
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

/** {@link OkfChanges} in a SQLite database. */
final class SqliteOkfChanges implements OkfChanges {

    private final Connection db;

    private SqliteOkfChanges(Connection db) {
        this.db = db;
    }

    /**
     * Opens the database and creates the table it lacks.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static SqliteOkfChanges open(String jdbcUrl) throws SQLException {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        Connection db = DriverManager.getConnection(jdbcUrl);
        try {
            try (Statement statement = db.createStatement()) {
                statement.execute("PRAGMA journal_mode=WAL");
                statement.execute("PRAGMA synchronous=FULL");
                statement.execute("PRAGMA busy_timeout=5000");
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS okf_changes (
                          binding_id TEXT NOT NULL,
                          asset_id TEXT NOT NULL,
                          connector_id TEXT NOT NULL,
                          connection_id TEXT NOT NULL,
                          change BLOB NOT NULL,
                          PRIMARY KEY (binding_id, asset_id)
                        )
                        """);
                statement.execute("""
                        CREATE INDEX IF NOT EXISTS okf_changes_by_connection
                          ON okf_changes (binding_id, connector_id, connection_id, asset_id)
                        """);
            }
            return new SqliteOkfChanges(db);
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    @Override
    public synchronized void put(String bindingId, Change change) {
        EntityRef ref = change.getEntity().getRef();
        String assetId = SinkRecords.assetId(ref);
        Change kept = OkfChanges.kept(previous(bindingId, assetId), change);
        try (PreparedStatement statement = db.prepareStatement("""
                INSERT INTO okf_changes (binding_id, asset_id, connector_id, connection_id, change)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (binding_id, asset_id) DO UPDATE SET change = excluded.change
                """)) {
            statement.setString(1, bindingId);
            statement.setString(2, assetId);
            statement.setString(3, ref.getConnectorId());
            statement.setString(4, ref.getConnectionId());
            statement.setBytes(5, kept.toByteArray());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("keep a change", e);
        }
    }

    private Change previous(String bindingId, String assetId) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT change FROM okf_changes WHERE binding_id = ? AND asset_id = ?")) {
            statement.setString(1, bindingId);
            statement.setString(2, assetId);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Change.parseFrom(result.getBytes(1)) : null;
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a change", e);
        }
    }

    @Override
    public synchronized List<Change> connection(String bindingId, String connectorId, String connectionId) {
        List<Change> found = new ArrayList<>();
        try (PreparedStatement statement = db.prepareStatement("""
                SELECT change FROM okf_changes
                WHERE binding_id = ? AND connector_id = ? AND connection_id = ? ORDER BY asset_id
                """)) {
            statement.setString(1, bindingId);
            statement.setString(2, connectorId);
            statement.setString(3, connectionId);
            try (ResultSet result = statement.executeQuery()) {
                while (result.next()) {
                    found.add(Change.parseFrom(result.getBytes(1)));
                }
            }
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a connection's changes", e);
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
