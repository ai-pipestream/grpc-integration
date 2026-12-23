package ai.pipestream.integration.sinks;

import ai.pipestream.integration.sinks.v1.OkfArchives;
import ai.pipestream.okf.BundleEntries;
import ai.pipestream.okf.CatalogEntry;
import ai.pipestream.okf.KnowledgeBundle.Archive;
import ai.pipestream.okf.MeasuredContent;
import ai.pipestream.okf.OkfEntries;
import ai.pipestream.okf.v1.OkfEntry;
import java.io.IOException;
import java.io.OutputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Set;

/**
 * The entries of a bundle as they were when the snapshot was taken, read
 * from the {@link OkfState}'s database row by row on a connection of its own.
 */
final class OkfSnapshot implements BundleEntries, AutoCloseable {

    private static final String ENTRIES = "SELECT entry, content_id, content_size, content_sha1 FROM okf_entries"
            + " WHERE bundle_id = ?";

    private final Connection db;
    private final long id;
    private final long version;
    private final long treeVersion;
    private final OkfArchives archives;
    private final Instant archivesAt;
    private final long writtenVersion;
    private final OkfBinding binding;

    /** Takes the rows of a query. */
    @FunctionalInterface
    private interface Rows {
        void accept(ResultSet row) throws SQLException, IOException;
    }

    /**
     * Reads through a connection whose transaction has begun; closing the snapshot closes it.
     *
     * @param db the connection
     * @param id the bundle's row
     * @param version the bundle's version
     * @param treeVersion the version its tree was brought up to
     * @param treePlace where that tree is, or {@code null} when there is none
     * @param archives the archives that may be beside that tree
     * @param archivesAt when they were written, or {@code null} when they are to be written at once
     * @param writtenVersion the version everything of it was written at
     * @param binding the binding last delivered to
     */
    OkfSnapshot(Connection db, long id, long version, long treeVersion, byte[] treePlace, OkfArchives archives,
            Instant archivesAt, long writtenVersion, OkfBinding binding) {
        this.db = db;
        this.id = id;
        this.version = version;
        boolean moved = !Arrays.equals(treePlace, binding.place());
        this.treeVersion = moved ? 0 : treeVersion;
        this.archives = moved ? OkfArchives.OKF_ARCHIVES_UNSPECIFIED : archives;
        this.archivesAt = moved ? null : archivesAt;
        this.writtenVersion = writtenVersion;
        this.binding = binding;
    }

    /** The bundle's row. */
    long id() {
        return id;
    }

    /** The bundle's version. */
    long version() {
        return version;
    }

    /** The binding last delivered to. */
    OkfBinding binding() {
        return binding;
    }

    /** Whether the tree at the binding's place lacks a change. */
    boolean treeBehind() {
        return treeVersion < version;
    }

    /** The archives that may be at the binding's place; both when nothing was written there yet. */
    OkfArchives archives() {
        return archives;
    }

    /** When the archives at the binding's place were written; null when they are to be written at once. */
    Instant archivesAt() {
        return archivesAt;
    }

    /** The archives that may be at the binding's place and that the binding does not name. */
    Set<Archive> droppedArchives() {
        Set<Archive> dropped = OkfBinding.archives(archives);
        dropped.removeAll(binding.archives());
        return dropped;
    }

    /**
     * How long the archives wait for the binding's interval. None wait when
     * one of them was not written yet.
     *
     * @param now the time
     * @return when they may be written, or {@code null} when that is now
     * @throws SinkFailure when the binding's times cannot be used
     */
    Instant archivesWait(Instant now) throws SinkFailure {
        Set<Archive> named = binding.archives();
        if (archivesAt == null || named.isEmpty() || !OkfBinding.archives(archives).containsAll(named)) {
            return null;
        }
        Instant end = archivesAt.plus(binding.timing().archiveInterval());
        return now.isBefore(archivesAt) || !now.isBefore(end) ? null : end;
    }

    /** Whether anything of the bundle lacks a change. */
    boolean behind() {
        return writtenVersion < version;
    }

    @Override
    public long count() throws IOException {
        long[] count = new long[1];
        rows(row -> count[0] = row.getLong(1), "SELECT COUNT(*) FROM okf_entries WHERE bundle_id = ?", id);
        return count[0];
    }

    @Override
    public void directories(Visitor<String> visitor) throws IOException {
        rows(row -> visitor.accept(row.getString(1)),
                "SELECT DISTINCT directory FROM okf_entries WHERE bundle_id = ? ORDER BY directory", id);
    }

    @Override
    public void listings(String directory, Visitor<Listing> visitor) throws IOException {
        rows(row -> visitor.accept(new Listing(row.getString(1), row.getString(2), row.getString(3),
                row.getString(4), row.getString(5))), "SELECT path, title, description, target_uri, kind"
                        + " FROM okf_entries WHERE bundle_id = ? AND directory = ? ORDER BY path", id, directory);
    }

    @Override
    public void entries(Visitor<CatalogEntry> visitor) throws IOException {
        rows(row -> visitor.accept(entry(row)), ENTRIES + " ORDER BY path", id);
    }

    @Override
    public void changed(Visitor<CatalogEntry> visitor) throws IOException {
        rows(row -> visitor.accept(entry(row)), ENTRIES + " AND version > ?", id, treeVersion);
    }

    /** The concept files no entry has any more, and the indexes of the directories they left empty. */
    @Override
    public void removed(Visitor<String> visitor) throws IOException {
        rows(row -> visitor.accept(row.getString(1)), "SELECT path FROM okf_removed WHERE bundle_id = ?", id);
        rows(row -> visitor.accept(row.getString(1) + "/index.md"), """
                SELECT DISTINCT directory FROM okf_removed AS gone
                WHERE bundle_id = ? AND directory <> '' AND NOT EXISTS (SELECT 1 FROM okf_entries AS kept
                  WHERE kept.bundle_id = gone.bundle_id AND kept.directory = gone.directory)
                """, id);
    }

    private CatalogEntry entry(ResultSet row) throws SQLException, IOException {
        String contentId = row.getString(2);
        return OkfEntries.catalogEntry(OkfEntry.parseFrom(row.getBytes(1)), contentId == null ? null
                : new MeasuredContent(row.getLong(3), row.getString(4), out -> content(contentId, out)));
    }

    private void content(String contentId, OutputStream out) throws IOException {
        rows(row -> out.write(row.getBytes(1)),
                "SELECT bytes FROM okf_chunks WHERE content_id = ? ORDER BY position", contentId);
    }

    private void rows(Rows visitor, String sql, Object... values) throws IOException {
        try (PreparedStatement statement = OkfState.prepare(db, sql, values);
                ResultSet found = statement.executeQuery()) {
            while (found.next()) {
                visitor.accept(found);
            }
        } catch (SQLException e) {
            throw OkfState.failed("read a bundle", e);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            db.close();
        } catch (SQLException e) {
            throw OkfState.failed("close a bundle", e);
        }
    }
}
