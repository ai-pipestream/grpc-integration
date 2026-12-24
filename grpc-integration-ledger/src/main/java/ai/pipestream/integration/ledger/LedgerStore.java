package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.SortedMap;
import java.util.function.Supplier;

/**
 * Where a {@link Ledger} keeps its rows, their history, the checkpoints and
 * the position sequence. The ledger calls a store from one thread at a time.
 */
interface LedgerStore extends AutoCloseable {

    /**
     * Runs {@code work} as one change: everything it stores is kept, or
     * nothing when it throws.
     *
     * @param work the reads and writes of one ledger call
     * @param <T> what the call answers
     * @return what {@code work} returned
     */
    <T> T atomic(Supplier<T> work);

    /**
     * Takes the next position of the sequence.
     *
     * @return a position larger than every one handed out before
     */
    long nextPosition();

    /**
     * Reads one row.
     *
     * @param assetId the row key
     * @return the row, or null when the store holds none
     */
    Asset row(String assetId);

    /**
     * Stores a row under its asset_id, replacing the one held.
     *
     * @param row the row
     */
    void put(Asset row);

    /**
     * Appends an entry to the history of its asset_id.
     *
     * @param entry what was recorded
     */
    void remember(Asset entry);

    /**
     * Reads a part of one row's history, newest first.
     *
     * @param assetId the row key
     * @param offset entries to skip from the newest
     * @param limit the most entries to return
     * @return the entries
     */
    List<Asset> history(String assetId, int offset, int limit);

    /**
     * Counts the history entries of one row.
     *
     * @param assetId the row key
     * @return the count
     */
    int historySize(String assetId);

    /**
     * Finds the revision a row held at a row version: that of the newest
     * history entry that was a write at or before it.
     *
     * @param assetId the row key
     * @param rowVersion the row version
     * @return the revision, or empty when the history holds none
     */
    String revisionAt(String assetId, long rowVersion);

    /**
     * Reads the checkpoint of a connection without its entries.
     *
     * @param connectionId the connection
     * @return the checkpoint, with no cursors, or null when none is stored
     */
    Checkpoint checkpoint(String connectionId);

    /**
     * Stores the checkpoint of its connection, replacing the one held. Its
     * entries stay as they are.
     *
     * @param checkpoint the checkpoint, with no cursors
     */
    void putCheckpoint(Checkpoint checkpoint);

    /**
     * One entry of a checkpoint.
     *
     * @param scopeId the row key of the scope; empty for the connection-wide entry
     * @param cursor the entry
     */
    record CheckpointEntry(String scopeId, ScopeCursor cursor) {
    }

    /**
     * Reads entries of a checkpoint, the connection-wide one first and then
     * in order of the scope's row key.
     *
     * @param connectionId the connection
     * @param scopeId entries after this one; null starts at the first
     * @param limit the most entries to return; fewer means none remain
     * @return the entries
     */
    List<CheckpointEntry> checkpointEntries(String connectionId, String scopeId, int limit);

    /**
     * Reads one entry of a checkpoint.
     *
     * @param connectionId the connection
     * @param scopeId the row key of the scope; empty for the connection-wide entry
     * @return the entry, or null when none is stored
     */
    ScopeCursor checkpointEntry(String connectionId, String scopeId);

    /**
     * Stores one entry of a checkpoint, replacing the one held.
     *
     * @param connectionId the connection
     * @param entry the entry
     */
    void putCheckpointEntry(String connectionId, CheckpointEntry entry);

    /**
     * Removes one entry of a checkpoint.
     *
     * @param connectionId the connection
     * @param scopeId the row key of the scope; empty for the connection-wide entry
     * @return true when the store held it
     */
    boolean removeCheckpointEntry(String connectionId, String scopeId);

    /**
     * One row a list read.
     *
     * @param assetId the row key
     * @param row the row, or null when the request's connection, kinds, status or scope exclude it
     */
    record Listed(String assetId, Asset row) {
    }

    /**
     * Reads the rows a list request may match, in asset_id order. It reads no
     * more rows than the limit, those it finds excluded included.
     *
     * @param assetId rows after this key; empty starts at the first
     * @param filter the list request
     * @param limit the most entries to return; fewer means no rows remain
     * @return one entry per row read; every row the request matches is among them
     */
    List<Listed> after(String assetId, ListAssetsRequest filter, int limit);

    /**
     * Reads the keys of the rows recorded under an entity as their scope or
     * derived from it by lineage, in asset_id order.
     *
     * @param parentId the row key of the entity
     * @param assetId rows after this key; empty starts at the first
     * @param limit the most keys to return; fewer means no rows remain
     * @return the keys, those of DELETED rows included
     */
    List<String> dependents(String parentId, String assetId, int limit);

    /**
     * A row and when a run last saw it.
     *
     * @param assetId the row key
     * @param seenPosition the row's seen_position
     */
    record Seen(String assetId, long seenPosition) {
    }

    /**
     * Finds the live rows with no lineage, of one kind of a connection, that
     * a run has seen and none has since a position, in seen_position order.
     *
     * @param connectionId the connection
     * @param scopeId the row key of the rows' scope; empty selects the rows with no scope
     * @param kind the kind
     * @param seenPosition rows whose seen_position is larger than this
     * @param beginPosition rows whose seen_position is less than this
     * @param limit the most rows to return; fewer means no rows remain
     * @return the rows
     */
    List<Seen> unseen(String connectionId, String scopeId, String kind, long seenPosition,
            long beginPosition, int limit);

    /**
     * Finds live rows whose access names an entity, also through
     * {@code all_of}, and was last written or refreshed before a position, in
     * access_position order.
     *
     * @param controlId the row key of the entity
     * @param connectionId only rows of this connection; empty for any
     * @param position rows whose access_position is less than this
     * @param limit the most rows to return; fewer means no rows remain
     * @return the rows
     */
    List<Asset> guarded(String controlId, String connectionId, long position, int limit);

    /**
     * Finds the next entity the access of a live row of a connection names,
     * also through {@code all_of}.
     *
     * @param connectionId the connection
     * @param controlId entities whose row key comes after this one; empty starts at the first
     * @return the row key of the entity, or null when none remains
     */
    String nextControl(String connectionId, String controlId);

    /**
     * The rows under one deleted row that its delete has still to mark.
     *
     * @param parentId the row key of the deleted row
     * @param position the position of the delete the cascade began with; a row seen after it is left alone
     * @param connectionId the connection of the row that delete named
     * @param reached the last dependent dealt with; empty for none
     * @param marks holds the run_id, deleted_at and observed_at every row marked gets
     */
    record Cascade(String parentId, long position, String connectionId, String reached, Asset marks) {
    }

    /**
     * Stores what a cascade has still to mark under one row, replacing the
     * entry of the same parent and position.
     *
     * @param cascade the entry
     */
    void putCascade(Cascade cascade);

    /**
     * Removes the entry of a parent and a position.
     *
     * @param cascade the entry
     */
    void removeCascade(Cascade cascade);

    /**
     * Reads the entry last added of the cascade that began at a position.
     *
     * @param position the position
     * @return the entry, or null when the cascade has nothing left to mark
     */
    Cascade cascade(long position);

    /**
     * Reads the entries of one parent.
     *
     * @param parentId the row key of the parent
     * @return the entries, by position
     */
    List<Cascade> cascades(String parentId);

    /**
     * Finds the cascades that have rows left to mark.
     *
     * @return the connection of each, by the position it began at
     */
    SortedMap<Long, String> cascades();

    /**
     * One row at the position it was read in the order of.
     *
     * @param position the row's row_version, or its change_position
     * @param row the row, or null when it was not among those asked for
     */
    record Positioned(long position, Asset row) {
    }

    /**
     * How far a sink binding or a POST hook has nothing left to do for a
     * connection.
     *
     * @param filter what the reader selected when the position was stored
     * @param position no row of the connection at this position or a smaller
     *     one is due for the reader under that filter
     */
    record Mark(String filter, long position) {
    }

    /**
     * Reads the rows of a connection that hold a row version, in row_version
     * order.
     *
     * @param connectionId the connection; empty for any
     * @param rowVersion rows whose row_version is larger than this
     * @param kinds the kinds whose rows are read; empty reads every kind
     * @param limit the most entries to return; fewer means no rows remain
     * @return one entry per row, of any kind
     */
    List<Positioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit);

    /**
     * Reads the rows of a connection that hold a change position, in
     * change_position order.
     *
     * @param connectionId the connection
     * @param changePosition rows whose change_position is larger than this
     * @param kinds the kinds whose rows are read; empty reads every kind
     * @param limit the most entries to return; fewer means no rows remain
     * @return one entry per row; the row is read only when it is live, not
     *     derived, and of one of the kinds
     */
    List<Positioned> changes(String connectionId, long changePosition, Set<String> kinds, int limit);

    /**
     * Reads the mark of a reader for a connection.
     *
     * @param reader what reads the rows: a binding or a hook, as the ledger names it
     * @param connectionId the connection
     * @return the mark, or null when none is stored
     */
    Mark mark(String reader, String connectionId);

    /**
     * Stores the mark of a reader for a connection, replacing the one held.
     *
     * @param reader what reads the rows
     * @param connectionId the connection
     * @param mark the mark
     */
    void putMark(String reader, String connectionId, Mark mark);

    /** Releases what the store holds open. */
    @Override
    void close();

    /**
     * Collects the row keys of every entity an access names, also through
     * {@code all_of}.
     *
     * @param access the access
     * @return the keys
     */
    static Set<String> controls(EntityAccess access) {
        Set<String> into = new HashSet<>();
        collect(access, into);
        return into;
    }

    private static void collect(EntityAccess access, Set<String> into) {
        for (EntityRef control : access.getControlsList()) {
            into.add(AssetIds.of(control));
        }
        for (EntityAccess ancestor : access.getAllOfList()) {
            collect(ancestor, into);
        }
    }
}
