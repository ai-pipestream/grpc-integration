package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityAccess;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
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
     * Reads the checkpoint of a connection.
     *
     * @param connectionId the connection
     * @return the checkpoint, or null when none is stored
     */
    Checkpoint checkpoint(String connectionId);

    /**
     * Stores the checkpoint of its connection, replacing the one held.
     *
     * @param checkpoint the checkpoint
     */
    void putCheckpoint(Checkpoint checkpoint);

    /**
     * Reads rows in asset_id order. A store may leave out rows the filter's
     * connector, connection, kinds, status, scope or derived_from exclude;
     * it returns every row those fields admit.
     *
     * @param assetId rows after this key; empty starts at the first
     * @param filter the list request
     * @param limit the most rows to return; fewer means no rows remain
     * @return the rows
     */
    List<Asset> after(String assetId, ListAssetsRequest filter, int limit);

    /**
     * Finds the live rows recorded under an entity as their scope or derived
     * from it by lineage.
     *
     * @param parent the entity
     * @return the rows, in asset_id order
     */
    List<Asset> dependents(EntityRef parent);

    /**
     * Finds the live rows with no lineage, of a connection and of some kinds,
     * that no run has seen since a position.
     *
     * @param connectionId the connection
     * @param kinds the kinds
     * @param scope rows of this scope; empty selects the rows with no scope
     * @param beginPosition rows whose seen_position is less than this
     * @return the rows, in asset_id order
     */
    List<Asset> unseen(String connectionId, Set<String> kinds, Optional<EntityRef> scope,
            long beginPosition);

    /**
     * Finds live rows whose access is stale: an entity it names, also
     * through {@code all_of}, has a change_position larger than the row's
     * access_position.
     *
     * @param controlId only rows made stale by this entity; empty for any
     * @param connectionId only rows of this connection; empty for any
     * @param limit the most rows to return
     * @return the rows, in asset_id order
     */
    List<Asset> stale(String controlId, String connectionId, int limit);

    /**
     * One row of a connection, at its row version.
     *
     * @param rowVersion the row's row_version
     * @param row the row, or null when its kind was not among those asked for
     */
    record Versioned(long rowVersion, Asset row) {
    }

    /**
     * How far a sink binding has nothing left to receive of a connection.
     *
     * @param filter what the binding selected when the position was stored
     * @param position no row of the connection with this row_version or a
     *     smaller one is due for the binding under that filter
     */
    record DeliveryMark(String filter, long position) {
    }

    /**
     * Reads the rows of a connection that hold a row version, in row_version
     * order.
     *
     * @param connectionId the connection
     * @param rowVersion rows whose row_version is larger than this
     * @param kinds the kinds whose rows are read; empty reads every kind
     * @param limit the most entries to return; fewer means no rows remain
     * @return one entry per row of the connection, of any kind
     */
    List<Versioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit);

    /**
     * Reads the delivery mark of a binding for a connection.
     *
     * @param bindingId the binding
     * @param connectionId the connection
     * @return the mark, or null when none is stored
     */
    DeliveryMark deliveryMark(String bindingId, String connectionId);

    /**
     * Stores the delivery mark of a binding for a connection, replacing the
     * one held.
     *
     * @param bindingId the binding
     * @param connectionId the connection
     * @param mark the mark
     */
    void putDeliveryMark(String bindingId, String connectionId, DeliveryMark mark);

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
