package ai.pipestream.integration.sinks;

import ai.pipestream.integration.catalog.SecretSeal;
import ai.pipestream.integration.sinks.v1.OkfArchives;
import ai.pipestream.integration.sinks.v1.OkfSinkSecrets;
import ai.pipestream.integration.sinks.v1.OkfSinkSettings;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.okf.BundleEntries;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.OkfPaths;
import ai.pipestream.okf.v1.OkfEntry;
import ai.pipestream.okf.v1.OkfStatus;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What the OKF sink has accepted, in a SQLite database: the latest entry of
 * each entity with the bytes of its resource, the settings and sealed
 * secrets of each binding, and how much of each bundle has been written.
 *
 * <p>Every change of a bundle gives it the next version, which the entry
 * that changed carries too. A bundle has the version its tree was last
 * brought up to, at which place, the archives that may be beside the tree
 * and when they were written, and the version of everything written of it;
 * what is newer is unwritten. Whatever a method kept is on disk when it
 * returns. One process at a time uses a database.
 */
final class OkfState implements AutoCloseable {

    /** Chunks dropped per transaction. */
    private static final int CHUNKS_AT_ONCE = 16;

    private static final System.Logger LOG = System.getLogger(OkfState.class.getName());

    private static final String[] SCHEMA = {
        """
        CREATE TABLE IF NOT EXISTS okf_bindings (
          binding_id TEXT PRIMARY KEY,
          settings BLOB NOT NULL,
          sealed_secrets BLOB NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS okf_bundles (
          bundle_id INTEGER PRIMARY KEY,
          binding_id TEXT NOT NULL,
          connector_id TEXT NOT NULL,
          connection_id TEXT NOT NULL,
          version INTEGER NOT NULL DEFAULT 0,
          tree_version INTEGER NOT NULL DEFAULT 0,
          tree_place BLOB,
          archives INTEGER NOT NULL DEFAULT 0,
          archives_at TEXT,
          written_version INTEGER NOT NULL DEFAULT 0,
          UNIQUE (binding_id, connector_id, connection_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS okf_entries (
          bundle_id INTEGER NOT NULL,
          asset_id TEXT NOT NULL,
          directory TEXT NOT NULL,
          path TEXT NOT NULL,
          title TEXT NOT NULL,
          description TEXT NOT NULL,
          target_uri TEXT NOT NULL,
          kind TEXT NOT NULL,
          deleted INTEGER NOT NULL,
          version INTEGER NOT NULL,
          content_id TEXT,
          content_size INTEGER,
          content_sha1 TEXT,
          entry BLOB NOT NULL,
          PRIMARY KEY (bundle_id, asset_id),
          UNIQUE (bundle_id, path)
        )
        """,
        "CREATE INDEX IF NOT EXISTS okf_entries_by_directory ON okf_entries (bundle_id, directory, path)",
        "CREATE INDEX IF NOT EXISTS okf_entries_by_version ON okf_entries (bundle_id, version)",
        """
        CREATE TABLE IF NOT EXISTS okf_removed (
          bundle_id INTEGER NOT NULL,
          path TEXT NOT NULL,
          directory TEXT NOT NULL,
          version INTEGER NOT NULL,
          PRIMARY KEY (bundle_id, path)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS okf_chunks (
          content_id TEXT NOT NULL,
          position INTEGER NOT NULL,
          bytes BLOB NOT NULL,
          PRIMARY KEY (content_id, position)
        )
        """,
    };

    private final String jdbcUrl;
    private final Connection db;
    private final SecretSeal seal;

    /** Work done in one transaction. */
    @FunctionalInterface
    private interface Work<T, E extends Exception> {
        T run() throws SQLException, IOException, E;
    }

    /** What a change replaced. */
    private record Before(String path, String contentId) {
    }

    private OkfState(String jdbcUrl, Connection db, SecretSeal seal) {
        this.jdbcUrl = jdbcUrl;
        this.db = db;
        this.seal = seal;
    }

    /**
     * Opens the database, creates the tables it lacks and drops the content
     * of deliveries that never finished.
     *
     * @param jdbcUrl {@code jdbc:sqlite:<file>}
     * @param seal seals the bindings' secrets
     * @return the open state
     * @throws SQLException when the database cannot be opened
     * @throws IllegalArgumentException when the database is not a file
     * @throws IllegalStateException when the seal does not open the secrets in it
     */
    static OkfState open(String jdbcUrl, SecretSeal seal) throws SQLException {
        return over(connect(jdbcUrl), jdbcUrl, seal);
    }

    /** {@link #open} on a connection to the database, which the state closes. */
    static OkfState over(Connection db, String jdbcUrl, SecretSeal seal) throws SQLException {
        try {
            try (Statement statement = db.createStatement()) {
                try (ResultSet main = statement.executeQuery(
                        "SELECT file FROM pragma_database_list WHERE name = 'main'")) {
                    if (!main.next() || main.getString(1) == null || main.getString(1).isEmpty()) {
                        throw new IllegalArgumentException("the database is not a file, so it would not outlive"
                                + " the process");
                    }
                }
                statement.execute("PRAGMA journal_mode=WAL");
                statement.execute("PRAGMA synchronous=FULL");
                for (String table : SCHEMA) {
                    statement.execute(table);
                }
                statement.execute("DELETE FROM okf_chunks WHERE content_id NOT IN"
                        + " (SELECT content_id FROM okf_entries WHERE content_id IS NOT NULL)");
                try (ResultSet secrets = statement.executeQuery("SELECT sealed_secrets FROM okf_bindings")) {
                    while (secrets.next()) {
                        seal.open(secrets.getBytes(1));
                    }
                }
            }
            db.setAutoCommit(false);
            return new OkfState(jdbcUrl, db, seal);
        } catch (SQLException | RuntimeException e) {
            db.close();
            throw e;
        }
    }

    /** Connects to the database. */
    static Connection connect(String jdbcUrl) throws SQLException {
        Connection db = DriverManager.getConnection(jdbcUrl);
        try (Statement statement = db.createStatement()) {
            statement.execute("PRAGMA busy_timeout=5000");
            return db;
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    /**
     * Starts the content of a delivery.
     *
     * @return where its bytes go; closed when the delivery is over
     */
    OkfStateContent content() {
        return new OkfStateContent(this);
    }

    /**
     * Keeps an entry as the latest of its entity. A deleted entity's entry
     * gives its path up to one that is not deleted, and is itself kept only
     * while no such entity has its path.
     *
     * @param bundle the bundle the entity belongs to
     * @param binding the binding it was delivered to
     * @param ref the entity
     * @param entry the entry, without the bytes of its resource
     * @param deleted whether the entity is deleted
     * @param content the bytes of the entry's resource, or {@code null} when it has none
     * @return whether the bundle changed
     * @throws SinkFailure INVALID_ARGUMENT when another entity has the entry's path
     * @throws IOException when the database cannot keep it
     */
    boolean keep(OkfBundleId bundle, OkfBinding binding, EntityRef ref, OkfEntry entry, boolean deleted,
            OkfStateContent content) throws SinkFailure, IOException {
        String asset = SinkRecords.assetId(ref);
        String[] dropped = new String[2];
        boolean changed = this.<Boolean, SinkFailure>transact("keep an entry", () -> {
            save(bundle.bindingId(), binding);
            long id = bundleRow(bundle);
            try (PreparedStatement holder = statement("SELECT asset_id, deleted, content_id FROM okf_entries"
                    + " WHERE bundle_id = ? AND path = ? AND asset_id <> ?", id, entry.getPath(), asset);
                    ResultSet found = holder.executeQuery()) {
                if (found.next()) {
                    if (deleted) {
                        return false;
                    }
                    if (!found.getBoolean(2)) {
                        throw SinkFailure.invalid("the OKF rules give " + asset + " the bundle path \""
                                + entry.getPath() + "\", which " + found.getString(1) + " has");
                    }
                    dropped[0] = found.getString(3);
                    update("DELETE FROM okf_entries WHERE bundle_id = ? AND asset_id = ?", id, found.getString(1));
                }
            }
            long version = nextVersion(id);
            Before before = before(id, asset);
            if (before != null) {
                dropped[1] = before.contentId();
                if (!before.path().equals(entry.getPath())) {
                    update("INSERT OR REPLACE INTO okf_removed (bundle_id, path, directory, version)"
                            + " VALUES (?, ?, ?, ?)", id, before.path(), OkfPaths.directory(before.path()), version);
                }
            }
            update("DELETE FROM okf_removed WHERE bundle_id = ? AND path = ?", id, entry.getPath());
            if (content != null) {
                content.keepRest();
            }
            BundleEntries.Listing listing = BundleEntries.Listing.of(OkfEntries.catalogEntry(entry, null));
            update("""
                    INSERT OR REPLACE INTO okf_entries (bundle_id, asset_id, directory, path, title, description,
                      target_uri, kind, deleted, version, content_id, content_size, content_sha1, entry)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, id, asset, OkfPaths.directory(listing.path()), listing.path(), listing.title(),
                    listing.description(), listing.targetUri(), listing.kind(), deleted, version,
                    content == null ? null : content.id(), content == null ? null : content.size(),
                    content == null ? null : content.sha1(), entry.toByteArray());
            return true;
        });
        for (String contentId : dropped) {
            if (changed && contentId != null) {
                drop(contentId);
            }
        }
        return changed;
    }

    /**
     * Marks the entry kept for an entity as deleted and its concept as deprecated.
     *
     * @param bundle the bundle the entity belongs to
     * @param binding the binding the delete was delivered to
     * @param ref the entity
     * @return whether an entry is kept for the entity
     * @throws IOException when the database cannot keep it
     */
    boolean delete(OkfBundleId bundle, OkfBinding binding, EntityRef ref) throws IOException {
        String asset = SinkRecords.assetId(ref);
        return this.<Boolean, RuntimeException>transact("keep a delete", () -> {
            save(bundle.bindingId(), binding);
            long id = bundleRow(bundle);
            OkfEntry entry;
            try (PreparedStatement kept = statement(
                    "SELECT entry FROM okf_entries WHERE bundle_id = ? AND asset_id = ?", id, asset);
                    ResultSet found = kept.executeQuery()) {
                if (!found.next()) {
                    return false;
                }
                entry = OkfEntry.parseFrom(found.getBytes(1));
            }
            update("UPDATE okf_entries SET deleted = 1, version = ?, entry = ? WHERE bundle_id = ? AND asset_id = ?",
                    nextVersion(id), deprecated(entry).toByteArray(), id, asset);
            return true;
        });
    }

    /**
     * An entry whose concept is deprecated.
     *
     * @param entry the entry
     * @return the entry with that status
     */
    static OkfEntry deprecated(OkfEntry entry) {
        return entry.toBuilder().setConcept(entry.getConcept().toBuilder()
                .setStatus(OkfStatus.OKF_STATUS_DEPRECATED)).build();
    }

    /**
     * The bundles with changes that are not written.
     *
     * @return the bundles and the bindings last delivered to
     * @throws IOException when the database cannot be read
     */
    Map<OkfBundleId, OkfBinding> unwritten() throws IOException {
        return this.<Map<OkfBundleId, OkfBinding>, RuntimeException>transact("read the unwritten bundles", () -> {
            Map<OkfBundleId, OkfBinding> bundles = new LinkedHashMap<>();
            try (PreparedStatement statement = statement("""
                    SELECT binding_id, connector_id, connection_id, settings, sealed_secrets
                    FROM okf_bundles JOIN okf_bindings USING (binding_id)
                    WHERE version > written_version ORDER BY bundle_id
                    """); ResultSet found = statement.executeQuery()) {
                while (found.next()) {
                    bundles.put(new OkfBundleId(found.getString(1), found.getString(2), found.getString(3)),
                            binding(found.getBytes(4), found.getBytes(5)));
                }
            }
            return bundles;
        });
    }

    /**
     * Reads a bundle as it is now, whatever is kept from here on.
     *
     * @param bundle a bundle an entry was kept for
     * @return its entries, open until closed
     * @throws IOException when the database cannot be read
     */
    OkfSnapshot snapshot(OkfBundleId bundle) throws IOException {
        try {
            Connection reader = connect(jdbcUrl);
            try {
                reader.setAutoCommit(false);
                try (PreparedStatement statement = prepare(reader, """
                        SELECT bundle_id, version, tree_version, tree_place, archives, archives_at, written_version,
                          settings, sealed_secrets
                        FROM okf_bundles JOIN okf_bindings USING (binding_id)
                        WHERE binding_id = ? AND connector_id = ? AND connection_id = ?
                        """, bundle.bindingId(), bundle.connectorId(), bundle.connectionId());
                        ResultSet found = statement.executeQuery()) {
                    if (!found.next()) {
                        throw new SQLException("nothing is kept of bundle " + bundle);
                    }
                    String archivesAt = found.getString(6);
                    return new OkfSnapshot(reader, found.getLong(1), found.getLong(2), found.getLong(3),
                            found.getBytes(4), OkfArchives.forNumber(found.getInt(5)),
                            archivesAt == null ? null : Instant.parse(archivesAt), found.getLong(7),
                            binding(found.getBytes(8), found.getBytes(9)));
                }
            } catch (SQLException | IOException | RuntimeException e) {
                reader.close();
                throw e;
            }
        } catch (SQLException e) {
            throw failed("read a bundle", e);
        }
    }

    /**
     * Notes that the tree of a bundle was brought up to a snapshot, beside the
     * archives the snapshot found.
     *
     * @param snapshot the snapshot
     * @throws IOException when the database cannot keep it
     */
    void treeWritten(OkfSnapshot snapshot) throws IOException {
        this.<Void, RuntimeException>transact("keep what was written", () -> {
            update("UPDATE okf_bundles SET tree_version = ?, tree_place = ? WHERE bundle_id = ?", snapshot.version(),
                    snapshot.binding().place(), snapshot.id());
            archives(snapshot.id(), snapshot.archives(), snapshot.archivesAt());
            update("DELETE FROM okf_removed WHERE bundle_id = ? AND version <= ?", snapshot.id(), snapshot.version());
            return null;
        });
    }

    /**
     * Notes that no archives but those the snapshot's binding names can be
     * beside its tree from here on.
     *
     * @param snapshot the snapshot
     * @param at when those were written, or {@code null} when they are to be written now
     * @throws IOException when the database cannot keep it
     */
    void archivesLeft(OkfSnapshot snapshot, Instant at) throws IOException {
        this.<Void, RuntimeException>transact("keep which archives there are", () -> {
            archives(snapshot.id(), snapshot.binding().settings().getArchives(), at);
            return null;
        });
    }

    /**
     * Notes that everything of a snapshot was written, the archives its
     * binding names last.
     *
     * @param snapshot the snapshot
     * @param at when they were written
     * @throws IOException when the database cannot keep it
     */
    void written(OkfSnapshot snapshot, Instant at) throws IOException {
        this.<Void, RuntimeException>transact("keep what was written", () -> {
            archives(snapshot.id(), snapshot.binding().settings().getArchives(), at);
            update("UPDATE okf_bundles SET written_version = ? WHERE bundle_id = ?", snapshot.version(),
                    snapshot.id());
            return null;
        });
    }

    private void archives(long bundleId, OkfArchives archives, Instant at) throws SQLException {
        update("UPDATE okf_bundles SET archives = ?, archives_at = ? WHERE bundle_id = ?", archives.getNumber(),
                at == null ? null : at.toString(), bundleId);
    }

    /**
     * Keeps one chunk of a content no entry has yet.
     *
     * @param contentId the content
     * @param position the chunk's place in it
     * @param bytes the chunk
     * @throws IOException when the database cannot keep it
     */
    void keepChunk(String contentId, int position, byte[] bytes) throws IOException {
        this.<Void, RuntimeException>transact("keep content", () -> {
            insertChunk(contentId, position, bytes);
            return null;
        });
    }

    /** Keeps the last chunk of a content in the transaction that keeps its entry. */
    void insertChunk(String contentId, int position, byte[] bytes) throws SQLException {
        update("INSERT INTO okf_chunks (content_id, position, bytes) VALUES (?, ?, ?)", contentId, position, bytes);
    }

    /**
     * Drops a content no entry has. What cannot be dropped is dropped when
     * the database is opened again.
     *
     * @param contentId the content
     */
    void drop(String contentId) {
        try {
            int dropped;
            do {
                dropped = this.<Integer, RuntimeException>transact("drop content", () -> update("""
                        DELETE FROM okf_chunks WHERE rowid IN
                          (SELECT rowid FROM okf_chunks WHERE content_id = ? LIMIT ?)
                        """, contentId, CHUNKS_AT_ONCE));
            } while (dropped == CHUNKS_AT_ONCE);
        } catch (IOException e) {
            LOG.log(System.Logger.Level.WARNING, "content {0} stays in the OKF sink''s database until it is opened"
                    + " again: {1}", contentId, e.toString());
        }
    }

    private void save(String bindingId, OkfBinding binding) throws SQLException, IOException {
        try (PreparedStatement statement = statement(
                "SELECT settings, sealed_secrets FROM okf_bindings WHERE binding_id = ?", bindingId);
                ResultSet found = statement.executeQuery()) {
            if (found.next() && binding(found.getBytes(1), found.getBytes(2)).equals(binding)) {
                return;
            }
        }
        update("INSERT OR REPLACE INTO okf_bindings (binding_id, settings, sealed_secrets) VALUES (?, ?, ?)",
                bindingId, binding.settings().toByteArray(), seal.seal(binding.secrets().toByteArray()));
    }

    private OkfBinding binding(byte[] settings, byte[] sealedSecrets) throws IOException {
        return new OkfBinding(OkfSinkSettings.parseFrom(settings), OkfSinkSecrets.parseFrom(seal.open(sealedSecrets)));
    }

    private long bundleRow(OkfBundleId bundle) throws SQLException {
        update("INSERT OR IGNORE INTO okf_bundles (binding_id, connector_id, connection_id) VALUES (?, ?, ?)",
                bundle.bindingId(), bundle.connectorId(), bundle.connectionId());
        try (PreparedStatement statement = statement("SELECT bundle_id FROM okf_bundles"
                + " WHERE binding_id = ? AND connector_id = ? AND connection_id = ?", bundle.bindingId(),
                bundle.connectorId(), bundle.connectionId()); ResultSet found = statement.executeQuery()) {
            found.next();
            return found.getLong(1);
        }
    }

    private long nextVersion(long bundleId) throws SQLException {
        update("UPDATE okf_bundles SET version = version + 1 WHERE bundle_id = ?", bundleId);
        try (PreparedStatement statement = statement("SELECT version FROM okf_bundles WHERE bundle_id = ?", bundleId);
                ResultSet found = statement.executeQuery()) {
            found.next();
            return found.getLong(1);
        }
    }

    private Before before(long bundleId, String asset) throws SQLException {
        try (PreparedStatement statement = statement("SELECT path, content_id FROM okf_entries"
                + " WHERE bundle_id = ? AND asset_id = ?", bundleId, asset);
                ResultSet found = statement.executeQuery()) {
            return found.next() ? new Before(found.getString(1), found.getString(2)) : null;
        }
    }

    private int update(String sql, Object... values) throws SQLException {
        try (PreparedStatement statement = statement(sql, values)) {
            return statement.executeUpdate();
        }
    }

    private PreparedStatement statement(String sql, Object... values) throws SQLException {
        return prepare(db, sql, values);
    }

    /**
     * Prepares a statement.
     *
     * @param db the connection
     * @param sql the statement
     * @param values its parameters, in order
     * @return the statement, to be closed
     * @throws SQLException when it cannot be prepared
     */
    static PreparedStatement prepare(Connection db, String sql, Object... values) throws SQLException {
        PreparedStatement statement = db.prepareStatement(sql);
        try {
            for (int i = 0; i < values.length; i++) {
                statement.setObject(i + 1, values[i]);
            }
            return statement;
        } catch (SQLException e) {
            statement.close();
            throw e;
        }
    }

    /** Commits what {@code work} did, or none of it when it fails. */
    private synchronized <T, E extends Exception> T transact(String what, Work<T, E> work) throws IOException, E {
        boolean committed = false;
        try {
            T result = work.run();
            db.commit();
            committed = true;
            return result;
        } catch (SQLException e) {
            throw failed(what, e);
        } finally {
            if (!committed) {
                rollback(what);
            }
        }
    }

    private void rollback(String what) {
        try {
            db.rollback();
        } catch (SQLException e) {
            LOG.log(System.Logger.Level.WARNING, "the OKF sink could not undo a failure to {0}: {1}", what,
                    e.toString());
        }
    }

    /**
     * The failure of the database to do something.
     *
     * @param what what it was asked for
     * @param e why it failed
     * @return the failure
     */
    static IOException failed(String what, SQLException e) {
        return new IOException("the OKF sink's database could not " + what + ": " + e.getMessage(), e);
    }

    @Override
    public synchronized void close() {
        try {
            db.close();
        } catch (SQLException e) {
            LOG.log(System.Logger.Level.WARNING, "closing the OKF sink''s database failed: {0}", e.toString());
        }
    }
}
