package ai.pipestream.integration.catalog;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/** A {@link CatalogStore} in one table of a SQLite database. */
final class SqliteCatalogStore implements CatalogStore {

    private final Connection db;

    private SqliteCatalogStore(Connection db) {
        this.db = db;
    }

    /**
     * Opens the database and creates the table it lacks.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @return the open store
     * @throws SQLException when the database cannot be opened
     */
    static SqliteCatalogStore open(String jdbcUrl) throws SQLException {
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
                statement.execute("""
                        CREATE TABLE IF NOT EXISTS catalog_entries (
                          tbl TEXT NOT NULL,
                          id TEXT NOT NULL,
                          payload BLOB NOT NULL,
                          PRIMARY KEY (tbl, id)
                        )
                        """);
            }
            db.commit();
            return new SqliteCatalogStore(db);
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
    public byte[] get(String table, String key) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT payload FROM catalog_entries WHERE tbl = ? AND id = ?")) {
            statement.setString(1, table);
            statement.setString(2, key);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? result.getBytes(1) : null;
            }
        } catch (SQLException e) {
            throw failed("read", e);
        }
    }

    @Override
    public void put(String table, String key, byte[] value) {
        try (PreparedStatement statement = db.prepareStatement("""
                INSERT INTO catalog_entries (tbl, id, payload) VALUES (?, ?, ?)
                ON CONFLICT (tbl, id) DO UPDATE SET payload = excluded.payload
                """)) {
            statement.setString(1, table);
            statement.setString(2, key);
            statement.setBytes(3, value);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("write", e);
        }
    }

    @Override
    public void delete(String table, String key) {
        try (PreparedStatement statement = db.prepareStatement(
                "DELETE FROM catalog_entries WHERE tbl = ? AND id = ?")) {
            statement.setString(1, table);
            statement.setString(2, key);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw failed("write", e);
        }
    }

    @Override
    public List<Entry> after(String table, String key, int limit) {
        try (PreparedStatement statement = db.prepareStatement(
                "SELECT id, payload FROM catalog_entries WHERE tbl = ? AND id > ? ORDER BY id LIMIT ?")) {
            statement.setString(1, table);
            statement.setString(2, key);
            statement.setInt(3, limit);
            try (ResultSet result = statement.executeQuery()) {
                List<Entry> page = new ArrayList<>();
                while (result.next()) {
                    page.add(new Entry(result.getString(1), result.getBytes(2)));
                }
                return page;
            }
        } catch (SQLException e) {
            throw failed("read", e);
        }
    }

    @Override
    public void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw failed("close", e);
        }
    }

    private static IllegalStateException failed(String what, Exception cause) {
        return new IllegalStateException("the catalog store could not " + what, cause);
    }
}
