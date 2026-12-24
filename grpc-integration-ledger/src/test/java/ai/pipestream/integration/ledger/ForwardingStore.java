package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;

import java.util.List;
import java.util.Set;
import java.util.SortedMap;
import java.util.function.Supplier;

/** A store that passes every call to another, for tests that change or count some of them. */
class ForwardingStore implements LedgerStore {

    private final LedgerStore store;

    ForwardingStore(LedgerStore store) {
        this.store = store;
    }

    @Override
    public <T> T atomic(Supplier<T> work) {
        return store.atomic(work);
    }

    @Override
    public long nextPosition() {
        return store.nextPosition();
    }

    @Override
    public Asset row(String assetId) {
        return store.row(assetId);
    }

    @Override
    public void put(Asset row) {
        store.put(row);
    }

    @Override
    public void remember(Asset entry) {
        store.remember(entry);
    }

    @Override
    public List<Asset> history(String assetId, int offset, int limit) {
        return store.history(assetId, offset, limit);
    }

    @Override
    public int historySize(String assetId) {
        return store.historySize(assetId);
    }

    @Override
    public String revisionAt(String assetId, long rowVersion) {
        return store.revisionAt(assetId, rowVersion);
    }

    @Override
    public Checkpoint checkpoint(String connectionId) {
        return store.checkpoint(connectionId);
    }

    @Override
    public void putCheckpoint(Checkpoint checkpoint) {
        store.putCheckpoint(checkpoint);
    }

    @Override
    public List<CheckpointEntry> checkpointEntries(String connectionId, String scopeId, int limit) {
        return store.checkpointEntries(connectionId, scopeId, limit);
    }

    @Override
    public ScopeCursor checkpointEntry(String connectionId, String scopeId) {
        return store.checkpointEntry(connectionId, scopeId);
    }

    @Override
    public void putCheckpointEntry(String connectionId, CheckpointEntry entry) {
        store.putCheckpointEntry(connectionId, entry);
    }

    @Override
    public boolean removeCheckpointEntry(String connectionId, String scopeId) {
        return store.removeCheckpointEntry(connectionId, scopeId);
    }

    @Override
    public List<Listed> after(String assetId, ListAssetsRequest filter, int limit) {
        return store.after(assetId, filter, limit);
    }

    @Override
    public List<String> dependents(String parentId, String assetId, int limit) {
        return store.dependents(parentId, assetId, limit);
    }

    @Override
    public List<Seen> unseen(String connectionId, String scopeId, String kind, long seenPosition,
            long beginPosition, int limit) {
        return store.unseen(connectionId, scopeId, kind, seenPosition, beginPosition, limit);
    }

    @Override
    public List<Asset> guarded(String controlId, String connectionId, long position, int limit) {
        return store.guarded(controlId, connectionId, position, limit);
    }

    @Override
    public String nextControl(String connectionId, String controlId) {
        return store.nextControl(connectionId, controlId);
    }

    @Override
    public void putCascade(Cascade cascade) {
        store.putCascade(cascade);
    }

    @Override
    public void removeCascade(Cascade cascade) {
        store.removeCascade(cascade);
    }

    @Override
    public Cascade cascade(long position) {
        return store.cascade(position);
    }

    @Override
    public List<Cascade> cascades(String parentId) {
        return store.cascades(parentId);
    }

    @Override
    public SortedMap<Long, String> cascades() {
        return store.cascades();
    }

    @Override
    public List<Positioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        return store.versions(connectionId, rowVersion, kinds, limit);
    }

    @Override
    public List<Positioned> changes(String connectionId, long changePosition, Set<String> kinds, int limit) {
        return store.changes(connectionId, changePosition, kinds, limit);
    }

    @Override
    public Mark mark(String reader, String connectionId) {
        return store.mark(reader, connectionId);
    }

    @Override
    public void putMark(String reader, String connectionId, Mark mark) {
        store.putMark(reader, connectionId, mark);
    }

    @Override
    public void close() {
        store.close();
    }
}
