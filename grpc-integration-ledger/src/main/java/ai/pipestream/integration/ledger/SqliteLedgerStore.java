package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ListAssetsRequest;
import com.google.protobuf.InvalidProtocolBufferException;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/**
 * A {@link LedgerStore} in a SQLite database. A row is kept as its protobuf
 * bytes beside the columns the scans select on; the entities a row is
 * derived from and the entities its access names have a table each.
 */
final class SqliteLedgerStore implements LedgerStore {

    private static final int DELETED = AssetStatus.ASSET_STATUS_DELETED_VALUE;

    private static final List<String> SCHEMA = List.of(
            """
            CREATE TABLE IF NOT EXISTS ledger_position (
              id INTEGER PRIMARY KEY CHECK (id = 1),
              position INTEGER NOT NULL
            )
            """,
            "INSERT OR IGNORE INTO ledger_position (id, position) VALUES (1, 0)",
            """
            CREATE TABLE IF NOT EXISTS ledger_rows (
              asset_id TEXT PRIMARY KEY,
              connector_id TEXT NOT NULL,
              connection_id TEXT NOT NULL,
              kind TEXT NOT NULL,
              status INTEGER NOT NULL,
              scope_id TEXT NOT NULL,
              derived INTEGER NOT NULL,
              has_access INTEGER NOT NULL,
              seen_position INTEGER NOT NULL,
              change_position INTEGER NOT NULL,
              access_position INTEGER NOT NULL,
              row_version INTEGER NOT NULL,
              payload BLOB NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS ledger_rows_scope ON ledger_rows (scope_id)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_kind ON ledger_rows (connection_id, kind)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_version ON ledger_rows (connection_id, row_version, kind)",
            """
            CREATE TABLE IF NOT EXISTS ledger_delivery_marks (
              binding_id TEXT NOT NULL,
              connection_id TEXT NOT NULL,
              filter TEXT NOT NULL,
              position INTEGER NOT NULL,
              PRIMARY KEY (binding_id, connection_id)
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS ledger_sources (
              source_id TEXT NOT NULL,
              asset_id TEXT NOT NULL,
              PRIMARY KEY (source_id, asset_id)
            )
            """,
            "CREATE INDEX IF NOT EXISTS ledger_sources_asset ON ledger_sources (asset_id)",
            """
            CREATE TABLE IF NOT EXISTS ledger_controls (
              control_id TEXT NOT NULL,
              asset_id TEXT NOT NULL,
              PRIMARY KEY (control_id, asset_id)
            )
            """,
            "CREATE INDEX IF NOT EXISTS ledger_controls_asset ON ledger_controls (asset_id)",
            """
            CREATE TABLE IF NOT EXISTS ledger_history (
              seq INTEGER PRIMARY KEY AUTOINCREMENT,
              asset_id TEXT NOT NULL,
              row_version INTEGER NOT NULL,
              revision_id TEXT NOT NULL,
              payload BLOB NOT NULL
            )
            """,
            "CREATE INDEX IF NOT EXISTS ledger_history_asset ON ledger_history (asset_id, seq)",
            """
            CREATE TABLE IF NOT EXISTS ledger_checkpoints (
              connection_id TEXT PRIMARY KEY,
              payload BLOB NOT NULL
            )
            """);

    private final Connection db;

    private SqliteLedgerStore(Connection db) {
        this.db = db;
    }

    /**
     * Opens the database and creates the tables it lacks.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static SqliteLedgerStore open(String jdbcUrl) throws SQLException {
        Objects.requireNonNull(jdbcUrl, "jdbcUrl");
        Connection db = DriverManager.getConnection(jdbcUrl);
        try {
            try (Statement statement = db.createStatement()) {
                statement.execute("PRAGMA journal_mode=WAL");
                statement.execute("PRAGMA synchronous=FULL");
                statement.execute("PRAGMA busy_timeout=5000");
            }
            db.setAutoCommit(false);
            try (Statement statement = db.createStatement()) {
                for (String sql : SCHEMA) {
                    statement.execute(sql);
                }
            }
            db.commit();
            return new SqliteLedgerStore(db);
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    @Override
    public <T> T atomic(Supplier<T> work) {
        T result;
        try {
            result = work.get();
        } catch (RuntimeException | Error failure) {
            rollback(failure);
            throw failure;
        }
        try {
            db.commit();
        } catch (SQLException e) {
            IllegalStateException failure = failed("commit", e);
            rollback(failure);
            throw failure;
        }
        return result;
    }

    private void rollback(Throwable failure) {
        try {
            db.rollback();
        } catch (SQLException e) {
            failure.addSuppressed(e);
        }
    }

    @Override
    public long nextPosition() {
        try (PreparedStatement statement = db.prepareStatement(
                "UPDATE ledger_position SET position = position + 1 WHERE id = 1 RETURNING position");
                ResultSet result = statement.executeQuery()) {
            if (!result.next()) {
                throw new IllegalStateException("the ledger store holds no position");
            }
            return result.getLong(1);
        } catch (SQLException e) {
            throw failed("take a position", e);
        }
    }

    @Override
    public Asset row(String assetId) {
        List<Asset> found = rows("SELECT payload FROM ledger_rows WHERE asset_id = ?", List.of(assetId));
        return found.isEmpty() ? null : found.get(0);
    }

    @Override
    public void put(Asset row) {
        String id = row.getAssetId();
        update("""
                INSERT INTO ledger_rows (asset_id, connector_id, connection_id, kind, status, scope_id,
                  derived, has_access, seen_position, change_position, access_position, row_version,
                  payload)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (asset_id) DO UPDATE SET
                  connector_id = excluded.connector_id, connection_id = excluded.connection_id,
                  kind = excluded.kind, status = excluded.status, scope_id = excluded.scope_id,
                  derived = excluded.derived, has_access = excluded.has_access,
                  seen_position = excluded.seen_position, change_position = excluded.change_position,
                  access_position = excluded.access_position, row_version = excluded.row_version,
                  payload = excluded.payload
                """,
                List.of(id, row.getRef().getConnectorId(), row.getRef().getConnectionId(),
                        row.getRef().getKind(), row.getStatusValue(), scopeId(row),
                        row.hasLineage() ? 1 : 0, row.hasAccess() ? 1 : 0, row.getSeenPosition(),
                        row.getChangePosition(), row.getAccessPosition(), row.getRowVersion(),
                        row.toByteArray()));
        update("DELETE FROM ledger_sources WHERE asset_id = ?", List.of(id));
        Set<String> sources = new LinkedHashSet<>();
        for (EntityRevision source : row.getLineage().getDerivedFromList()) {
            sources.add(AssetIds.of(source.getRef()));
        }
        for (String source : sources) {
            update("INSERT INTO ledger_sources (source_id, asset_id) VALUES (?, ?)", List.of(source, id));
        }
        update("DELETE FROM ledger_controls WHERE asset_id = ?", List.of(id));
        for (String control : LedgerStore.controls(row.getAccess())) {
            update("INSERT INTO ledger_controls (control_id, asset_id) VALUES (?, ?)",
                    List.of(control, id));
        }
    }

    @Override
    public void remember(Asset entry) {
        update("INSERT INTO ledger_history (asset_id, row_version, revision_id, payload) VALUES (?, ?, ?, ?)",
                List.of(entry.getAssetId(), entry.getRowVersion(), entry.getRevisionId(),
                        entry.toByteArray()));
    }

    @Override
    public List<Asset> history(String assetId, int offset, int limit) {
        return rows("SELECT payload FROM ledger_history WHERE asset_id = ? ORDER BY seq DESC LIMIT ? OFFSET ?",
                List.of(assetId, limit, offset));
    }

    @Override
    public int historySize(String assetId) {
        try (PreparedStatement statement = prepare(
                "SELECT COUNT(*) FROM ledger_history WHERE asset_id = ?", List.of(assetId));
                ResultSet result = statement.executeQuery()) {
            result.next();
            return result.getInt(1);
        } catch (SQLException e) {
            throw failed("count a history", e);
        }
    }

    @Override
    public String revisionAt(String assetId, long rowVersion) {
        try (PreparedStatement statement = prepare("""
                SELECT revision_id FROM ledger_history
                WHERE asset_id = ? AND row_version > 0 AND row_version <= ?
                ORDER BY seq DESC LIMIT 1
                """, List.of(assetId, rowVersion));
                ResultSet result = statement.executeQuery()) {
            return result.next() ? result.getString(1) : "";
        } catch (SQLException e) {
            throw failed("read a history", e);
        }
    }

    @Override
    public Checkpoint checkpoint(String connectionId) {
        try (PreparedStatement statement = prepare(
                "SELECT payload FROM ledger_checkpoints WHERE connection_id = ?", List.of(connectionId));
                ResultSet result = statement.executeQuery()) {
            return result.next() ? Checkpoint.parseFrom(result.getBytes(1)) : null;
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a checkpoint", e);
        }
    }

    @Override
    public void putCheckpoint(Checkpoint checkpoint) {
        update("""
                INSERT INTO ledger_checkpoints (connection_id, payload) VALUES (?, ?)
                ON CONFLICT (connection_id) DO UPDATE SET payload = excluded.payload
                """, List.of(checkpoint.getConnectionId(), checkpoint.toByteArray()));
    }

    @Override
    public List<Asset> after(String assetId, ListAssetsRequest filter, int limit) {
        StringBuilder sql = new StringBuilder("SELECT payload FROM ledger_rows WHERE asset_id > ?");
        List<Object> parameters = new ArrayList<>();
        parameters.add(assetId);
        if (!filter.getConnectorId().isEmpty()) {
            sql.append(" AND connector_id = ?");
            parameters.add(filter.getConnectorId());
        }
        if (!filter.getConnectionId().isEmpty()) {
            sql.append(" AND connection_id = ?");
            parameters.add(filter.getConnectionId());
        }
        if (filter.getKindsCount() > 0) {
            sql.append(" AND kind IN (").append(marks(filter.getKindsCount())).append(')');
            parameters.addAll(filter.getKindsList());
        }
        if (filter.getStatus() != AssetStatus.ASSET_STATUS_UNSPECIFIED) {
            sql.append(" AND status = ?");
            parameters.add(filter.getStatusValue());
        }
        if (filter.hasScope()) {
            sql.append(" AND scope_id = ?");
            parameters.add(AssetIds.of(filter.getScope()));
        }
        if (filter.hasDerivedFrom()) {
            sql.append(" AND asset_id IN (SELECT asset_id FROM ledger_sources WHERE source_id = ?)");
            parameters.add(AssetIds.of(filter.getDerivedFrom()));
        }
        sql.append(" ORDER BY asset_id LIMIT ?");
        parameters.add(limit);
        return rows(sql.toString(), parameters);
    }

    @Override
    public List<Asset> dependents(EntityRef parent) {
        String id = AssetIds.of(parent);
        return rows("""
                SELECT payload FROM ledger_rows
                WHERE status <> ? AND (scope_id = ?
                  OR asset_id IN (SELECT asset_id FROM ledger_sources WHERE source_id = ?))
                ORDER BY asset_id
                """, List.of(DELETED, id, id));
    }

    @Override
    public List<Asset> unseen(String connectionId, Set<String> kinds, Optional<EntityRef> scope,
            long beginPosition) {
        List<Object> parameters = new ArrayList<>();
        parameters.add(DELETED);
        parameters.add(connectionId);
        parameters.add(scope.map(AssetIds::of).orElse(""));
        parameters.add(beginPosition);
        parameters.addAll(kinds);
        return rows("SELECT payload FROM ledger_rows WHERE status <> ? AND derived = 0"
                + " AND connection_id = ? AND scope_id = ? AND seen_position < ?"
                + " AND kind IN (" + marks(kinds.size()) + ") ORDER BY asset_id", parameters);
    }

    @Override
    public List<Asset> stale(String controlId, String connectionId, int limit) {
        StringBuilder sql = new StringBuilder("""
                SELECT r.payload FROM ledger_rows r
                WHERE r.status <> ? AND r.has_access = 1
                """);
        List<Object> parameters = new ArrayList<>();
        parameters.add(DELETED);
        if (!connectionId.isEmpty()) {
            sql.append(" AND r.connection_id = ?");
            parameters.add(connectionId);
        }
        sql.append("""
                 AND EXISTS (SELECT 1 FROM ledger_controls c
                   JOIN ledger_rows g ON g.asset_id = c.control_id
                   WHERE c.asset_id = r.asset_id AND g.change_position > r.access_position
                """);
        if (!controlId.isEmpty()) {
            sql.append(" AND c.control_id = ?");
            parameters.add(controlId);
        }
        sql.append(") ORDER BY r.asset_id LIMIT ?");
        parameters.add(limit);
        return rows(sql.toString(), parameters);
    }

    @Override
    public List<Versioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        List<Object> parameters = new ArrayList<>();
        String payload = "payload";
        if (!kinds.isEmpty()) {
            payload = "CASE WHEN kind IN (" + marks(kinds.size()) + ") THEN payload END";
            parameters.addAll(kinds);
        }
        parameters.add(connectionId);
        parameters.add(rowVersion);
        parameters.add(limit);
        try (PreparedStatement statement = prepare("SELECT row_version, " + payload + " FROM ledger_rows"
                + " WHERE connection_id = ? AND row_version > ? ORDER BY row_version LIMIT ?", parameters);
                ResultSet result = statement.executeQuery()) {
            List<Versioned> page = new ArrayList<>();
            while (result.next()) {
                byte[] row = result.getBytes(2);
                page.add(new Versioned(result.getLong(1), row == null ? null : Asset.parseFrom(row)));
            }
            return page;
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read", e);
        }
    }

    @Override
    public DeliveryMark deliveryMark(String bindingId, String connectionId) {
        try (PreparedStatement statement = prepare(
                "SELECT filter, position FROM ledger_delivery_marks WHERE binding_id = ? AND connection_id = ?",
                List.of(bindingId, connectionId));
                ResultSet result = statement.executeQuery()) {
            return result.next() ? new DeliveryMark(result.getString(1), result.getLong(2)) : null;
        } catch (SQLException e) {
            throw failed("read a delivery mark", e);
        }
    }

    @Override
    public void putDeliveryMark(String bindingId, String connectionId, DeliveryMark mark) {
        update("""
                INSERT INTO ledger_delivery_marks (binding_id, connection_id, filter, position)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (binding_id, connection_id) DO UPDATE SET
                  filter = excluded.filter, position = excluded.position
                """, List.of(bindingId, connectionId, mark.filter(), mark.position()));
    }

    @Override
    public void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw failed("close", e);
        }
    }

    private static String scopeId(Asset row) {
        return row.hasScope() ? AssetIds.of(row.getScope()) : "";
    }

    private static String marks(int count) {
        return String.join(", ", java.util.Collections.nCopies(count, "?"));
    }

    private PreparedStatement prepare(String sql, List<?> parameters) throws SQLException {
        PreparedStatement statement = db.prepareStatement(sql);
        try {
            for (int i = 0; i < parameters.size(); i++) {
                Object value = parameters.get(i);
                switch (value) {
                    case String text -> statement.setString(i + 1, text);
                    case Integer number -> statement.setInt(i + 1, number);
                    case Long number -> statement.setLong(i + 1, number);
                    case byte[] bytes -> statement.setBytes(i + 1, bytes);
                    default -> throw new IllegalArgumentException(
                            "no SQL type for " + value.getClass().getName());
                }
            }
            return statement;
        } catch (SQLException | RuntimeException e) {
            statement.close();
            throw e;
        }
    }

    private void update(String sql, List<?> parameters) {
        try (PreparedStatement statement = prepare(sql, parameters)) {
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("write", e);
        }
    }

    private List<Asset> rows(String sql, List<?> parameters) {
        try (PreparedStatement statement = prepare(sql, parameters);
                ResultSet result = statement.executeQuery()) {
            List<Asset> rows = new ArrayList<>();
            while (result.next()) {
                rows.add(Asset.parseFrom(result.getBytes(1)));
            }
            return rows;
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read", e);
        }
    }

    private static IllegalStateException failed(String what, Exception cause) {
        return new IllegalStateException("the ledger store could not " + what, cause);
    }
}
