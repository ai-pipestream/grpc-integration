package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;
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
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Supplier;

/**
 * A {@link LedgerStore} in a SQLite database. A row is kept as its protobuf
 * bytes beside the columns the scans select on; the entities a row is
 * derived from and the entities its access names have a table each.
 */
final class SqliteLedgerStore implements LedgerStore {

    /** The condition of the index of the rows a reconcile looks through. */
    private static final String UNDERIVED = "derived = 0 AND status <> " + AssetStatus.ASSET_STATUS_DELETED_VALUE;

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
            "CREATE INDEX IF NOT EXISTS ledger_rows_scope ON ledger_rows (scope_id, asset_id)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_kind ON ledger_rows (connection_id, kind, asset_id)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_connection ON ledger_rows (connection_id, asset_id)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_unseen ON ledger_rows"
                    + " (connection_id, scope_id, kind, seen_position) WHERE " + UNDERIVED,
            "CREATE INDEX IF NOT EXISTS ledger_rows_version ON ledger_rows (connection_id, row_version, kind)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_written ON ledger_rows (row_version)",
            "CREATE INDEX IF NOT EXISTS ledger_rows_change ON ledger_rows (connection_id, change_position, kind)",
            """
            CREATE TABLE IF NOT EXISTS ledger_marks (
              reader TEXT NOT NULL,
              connection_id TEXT NOT NULL,
              filter TEXT NOT NULL,
              position INTEGER NOT NULL,
              PRIMARY KEY (reader, connection_id)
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
              connection_id TEXT NOT NULL,
              live INTEGER NOT NULL,
              access_position INTEGER NOT NULL,
              PRIMARY KEY (control_id, asset_id)
            )
            """,
            "CREATE INDEX IF NOT EXISTS ledger_controls_asset ON ledger_controls (asset_id)",
            "CREATE INDEX IF NOT EXISTS ledger_controls_guarded ON ledger_controls"
                    + " (control_id, access_position) WHERE live = 1",
            "CREATE INDEX IF NOT EXISTS ledger_controls_connection ON ledger_controls"
                    + " (connection_id, control_id, access_position) WHERE live = 1",
            """
            CREATE TABLE IF NOT EXISTS ledger_cascades (
              seq INTEGER PRIMARY KEY AUTOINCREMENT,
              position INTEGER NOT NULL,
              parent_id TEXT NOT NULL,
              connection_id TEXT NOT NULL,
              reached TEXT NOT NULL,
              marks BLOB NOT NULL,
              UNIQUE (parent_id, position)
            )
            """,
            "CREATE INDEX IF NOT EXISTS ledger_cascades_position ON ledger_cascades (position, seq)",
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
              header BLOB NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS ledger_checkpoint_entries (
              connection_id TEXT NOT NULL,
              scope_id TEXT NOT NULL,
              payload BLOB NOT NULL,
              PRIMARY KEY (connection_id, scope_id)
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
        return over(DriverManager.getConnection(Objects.requireNonNull(jdbcUrl, "jdbcUrl")));
    }

    /**
     * Creates the tables a database lacks and keeps the ledger in it.
     *
     * @param db the connection, which the store closes
     * @return the open store
     * @throws SQLException when the tables cannot be created
     */
    static SqliteLedgerStore over(Connection db) throws SQLException {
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
            update("""
                    INSERT INTO ledger_controls (control_id, asset_id, connection_id, live, access_position)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    List.of(control, id, row.getRef().getConnectionId(),
                            row.getStatus() == AssetStatus.ASSET_STATUS_DELETED ? 0 : 1, row.getAccessPosition()));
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
                "SELECT header FROM ledger_checkpoints WHERE connection_id = ?", List.of(connectionId));
                ResultSet result = statement.executeQuery()) {
            return result.next() ? Checkpoint.parseFrom(result.getBytes(1)) : null;
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read a checkpoint", e);
        }
    }

    @Override
    public void putCheckpoint(Checkpoint checkpoint) {
        update("""
                INSERT INTO ledger_checkpoints (connection_id, header) VALUES (?, ?)
                ON CONFLICT (connection_id) DO UPDATE SET header = excluded.header
                """, List.of(checkpoint.getConnectionId(), checkpoint.toByteArray()));
    }

    @Override
    public List<CheckpointEntry> checkpointEntries(String connectionId, String scopeId, int limit) {
        List<Object> parameters = new ArrayList<>(List.of(connectionId));
        if (scopeId != null) {
            parameters.add(scopeId);
        }
        parameters.add(limit);
        return read("SELECT scope_id, payload FROM ledger_checkpoint_entries WHERE connection_id = ?"
                + (scopeId == null ? "" : " AND scope_id > ?") + " ORDER BY scope_id LIMIT ?", parameters,
                result -> new CheckpointEntry(result.getString(1), ScopeCursor.parseFrom(result.getBytes(2))));
    }

    @Override
    public ScopeCursor checkpointEntry(String connectionId, String scopeId) {
        List<ScopeCursor> held = read(
                "SELECT payload FROM ledger_checkpoint_entries WHERE connection_id = ? AND scope_id = ?",
                List.of(connectionId, scopeId), result -> ScopeCursor.parseFrom(result.getBytes(1)));
        return held.isEmpty() ? null : held.getFirst();
    }

    @Override
    public void putCheckpointEntry(String connectionId, CheckpointEntry entry) {
        update("""
                INSERT INTO ledger_checkpoint_entries (connection_id, scope_id, payload) VALUES (?, ?, ?)
                ON CONFLICT (connection_id, scope_id) DO UPDATE SET payload = excluded.payload
                """, List.of(connectionId, entry.scopeId(), entry.cursor().toByteArray()));
    }

    @Override
    public boolean removeCheckpointEntry(String connectionId, String scopeId) {
        return update("DELETE FROM ledger_checkpoint_entries WHERE connection_id = ? AND scope_id = ?",
                List.of(connectionId, scopeId)) > 0;
    }

    @Override
    public List<Listed> after(String assetId, ListAssetsRequest filter, int limit) {
        Selection selection = Selection.of(filter, assetId);
        List<Object> parameters = new ArrayList<>();
        StringBuilder admitted = new StringBuilder("1 = 1");
        if (!filter.getConnectionId().isEmpty()) {
            admitted.append(" AND r.connection_id = ?");
            parameters.add(filter.getConnectionId());
        }
        if (filter.getKindsCount() > 0) {
            admitted.append(" AND r.kind IN (").append(marks(filter.getKindsCount())).append(')');
            parameters.addAll(filter.getKindsList());
        }
        if (filter.getStatus() != AssetStatus.ASSET_STATUS_UNSPECIFIED) {
            admitted.append(" AND r.status = ?");
            parameters.add(filter.getStatusValue());
        }
        if (filter.hasScope()) {
            admitted.append(" AND r.scope_id = ?");
            parameters.add(AssetIds.of(filter.getScope()));
        }
        List<String> reads = new ArrayList<>();
        for (List<String> key : selection.keys()) {
            reads.add("SELECT asset_id FROM " + switch (selection.by()) {
                case SOURCE -> "ledger_sources WHERE source_id = ?";
                case CONTROL -> "ledger_controls WHERE control_id = ?";
                case SCOPE -> "ledger_rows WHERE scope_id = ?";
                case KIND -> "ledger_rows WHERE connection_id = ? AND kind = ?";
                case CONNECTION -> "ledger_rows WHERE connection_id = ?";
                case ALL -> "ledger_rows WHERE 1 = 1";
            } + " AND asset_id > ?" + (selection.to().isEmpty() ? "" : " AND asset_id < ?"));
            parameters.addAll(key);
            parameters.add(selection.from());
            if (!selection.to().isEmpty()) {
                parameters.add(selection.to());
            }
        }
        parameters.add(limit);
        return read("SELECT r.asset_id, CASE WHEN " + admitted + " THEN r.payload END FROM ("
                + String.join(" UNION ", reads) + " ORDER BY asset_id LIMIT ?) k"
                + " CROSS JOIN ledger_rows r ON r.asset_id = k.asset_id ORDER BY k.asset_id", parameters,
                result -> new Listed(result.getString(1), asset(result.getBytes(2))));
    }

    @Override
    public List<String> dependents(String parentId, String assetId, int limit) {
        return read("""
                SELECT asset_id FROM ledger_rows WHERE scope_id = ? AND asset_id > ?
                UNION SELECT asset_id FROM ledger_sources WHERE source_id = ? AND asset_id > ?
                ORDER BY asset_id LIMIT ?
                """, List.of(parentId, assetId, parentId, assetId, limit), result -> result.getString(1));
    }

    @Override
    public List<Seen> unseen(String connectionId, String scopeId, String kind, long seenPosition,
            long beginPosition, int limit) {
        return read("SELECT asset_id, seen_position FROM ledger_rows WHERE connection_id = ? AND scope_id = ?"
                + " AND kind = ? AND seen_position > ? AND seen_position < ? AND " + UNDERIVED
                + " ORDER BY seen_position LIMIT ?",
                List.of(connectionId, scopeId, kind, seenPosition, beginPosition, limit),
                result -> new Seen(result.getString(1), result.getLong(2)));
    }

    @Override
    public List<Asset> guarded(String controlId, String connectionId, long position, int limit) {
        List<Object> parameters = new ArrayList<>(List.of(controlId));
        if (!connectionId.isEmpty()) {
            parameters.add(connectionId);
        }
        parameters.add(position);
        parameters.add(limit);
        return rows("SELECT r.payload FROM (SELECT asset_id, access_position FROM ledger_controls"
                + " WHERE control_id = ?" + (connectionId.isEmpty() ? "" : " AND connection_id = ?")
                + " AND live = 1 AND access_position < ? ORDER BY access_position LIMIT ?) c"
                + " CROSS JOIN ledger_rows r ON r.asset_id = c.asset_id ORDER BY c.access_position", parameters);
    }

    @Override
    public String nextControl(String connectionId, String controlId) {
        List<String> next = read("SELECT control_id FROM ledger_controls WHERE connection_id = ? AND live = 1"
                + " AND control_id > ? ORDER BY control_id LIMIT 1",
                List.of(connectionId, controlId), result -> result.getString(1));
        return next.isEmpty() ? null : next.get(0);
    }

    @Override
    public void putCascade(Cascade cascade) {
        update("""
                INSERT INTO ledger_cascades (position, parent_id, connection_id, reached, marks)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (parent_id, position) DO UPDATE SET reached = excluded.reached
                """, List.of(cascade.position(), cascade.parentId(), cascade.connectionId(), cascade.reached(),
                        cascade.marks().toByteArray()));
    }

    @Override
    public void removeCascade(Cascade cascade) {
        update("DELETE FROM ledger_cascades WHERE parent_id = ? AND position = ?",
                List.of(cascade.parentId(), cascade.position()));
    }

    @Override
    public Cascade cascade(long position) {
        List<Cascade> last = cascades("position = ? ORDER BY seq DESC LIMIT 1", position);
        return last.isEmpty() ? null : last.get(0);
    }

    @Override
    public List<Cascade> cascades(String parentId) {
        return cascades("parent_id = ? ORDER BY position", parentId);
    }

    private List<Cascade> cascades(String selected, Object parameter) {
        return read("SELECT parent_id, position, connection_id, reached, marks FROM ledger_cascades WHERE " + selected,
                List.of(parameter), result -> new Cascade(result.getString(1), result.getLong(2),
                        result.getString(3), result.getString(4), Asset.parseFrom(result.getBytes(5))));
    }

    @Override
    public SortedMap<Long, String> cascades() {
        SortedMap<Long, String> found = new TreeMap<>();
        read("SELECT DISTINCT position, connection_id FROM ledger_cascades", List.of(),
                result -> found.put(result.getLong(1), result.getString(2)));
        return found;
    }

    @Override
    public List<Positioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        List<Object> parameters = new ArrayList<>();
        String payload = "payload";
        if (!kinds.isEmpty()) {
            payload = "CASE WHEN kind IN (" + marks(kinds.size()) + ") THEN payload END";
            parameters.addAll(kinds);
        }
        if (!connectionId.isEmpty()) {
            parameters.add(connectionId);
        }
        parameters.add(rowVersion);
        parameters.add(limit);
        return read("SELECT row_version, " + payload + " FROM ledger_rows WHERE "
                + (connectionId.isEmpty() ? "" : "connection_id = ? AND ")
                + "row_version > ? ORDER BY row_version LIMIT ?", parameters,
                result -> new Positioned(result.getLong(1), asset(result.getBytes(2))));
    }

    @Override
    public List<Positioned> changes(String connectionId, long changePosition, Set<String> kinds, int limit) {
        List<Object> parameters = new ArrayList<>(kinds);
        parameters.addAll(List.of(connectionId, changePosition, limit));
        return read("SELECT change_position, CASE WHEN " + UNDERIVED
                + (kinds.isEmpty() ? "" : " AND kind IN (" + marks(kinds.size()) + ")") + " THEN payload END"
                + " FROM ledger_rows WHERE connection_id = ? AND change_position > ?"
                + " ORDER BY change_position LIMIT ?", parameters,
                result -> new Positioned(result.getLong(1), asset(result.getBytes(2))));
    }

    @Override
    public Mark mark(String reader, String connectionId) {
        List<Mark> held = read("SELECT filter, position FROM ledger_marks WHERE reader = ? AND connection_id = ?",
                List.of(reader, connectionId), result -> new Mark(result.getString(1), result.getLong(2)));
        return held.isEmpty() ? null : held.getFirst();
    }

    @Override
    public void putMark(String reader, String connectionId, Mark mark) {
        update("""
                INSERT INTO ledger_marks (reader, connection_id, filter, position)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (reader, connection_id) DO UPDATE SET
                  filter = excluded.filter, position = excluded.position
                """, List.of(reader, connectionId, mark.filter(), mark.position()));
    }

    @Override
    public void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw failed("close", e);
        }
    }

    private static Asset asset(byte[] payload) throws InvalidProtocolBufferException {
        return payload == null ? null : Asset.parseFrom(payload);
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

    private int update(String sql, List<?> parameters) {
        try (PreparedStatement statement = prepare(sql, parameters)) {
            return statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("write", e);
        }
    }

    private List<Asset> rows(String sql, List<?> parameters) {
        return read(sql, parameters, result -> Asset.parseFrom(result.getBytes(1)));
    }

    /** Reads one entry from the current row of a result. */
    private interface Entry<T> {
        T of(ResultSet result) throws SQLException, InvalidProtocolBufferException;
    }

    private <T> List<T> read(String sql, List<?> parameters, Entry<T> entry) {
        try (PreparedStatement statement = prepare(sql, parameters);
                ResultSet result = statement.executeQuery()) {
            List<T> found = new ArrayList<>();
            while (result.next()) {
                found.add(entry.of(result));
            }
            return found;
        } catch (SQLException | InvalidProtocolBufferException e) {
            throw failed("read", e);
        }
    }

    private static IllegalStateException failed(String what, Exception cause) {
        return new IllegalStateException("the ledger store could not " + what, cause);
    }
}
