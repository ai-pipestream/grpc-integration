package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.ListAssetsRequest;

import java.util.List;
import java.util.Optional;
import java.util.Set;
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
    public List<Asset> after(String assetId, ListAssetsRequest filter, int limit) {
        return store.after(assetId, filter, limit);
    }

    @Override
    public List<Asset> dependents(EntityRef parent) {
        return store.dependents(parent);
    }

    @Override
    public List<Asset> unseen(String connectionId, Set<String> kinds, Optional<EntityRef> scope,
            long beginPosition) {
        return store.unseen(connectionId, kinds, scope, beginPosition);
    }

    @Override
    public List<Asset> stale(String controlId, String connectionId, int limit) {
        return store.stale(controlId, connectionId, limit);
    }

    @Override
    public List<Versioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        return store.versions(connectionId, rowVersion, kinds, limit);
    }

    @Override
    public DeliveryMark deliveryMark(String bindingId, String connectionId) {
        return store.deliveryMark(bindingId, connectionId);
    }

    @Override
    public void putDeliveryMark(String bindingId, String connectionId, DeliveryMark mark) {
        store.putDeliveryMark(bindingId, connectionId, mark);
    }

    @Override
    public void close() {
        store.close();
    }
}
