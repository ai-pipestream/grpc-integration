package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRef;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ListAssetsRequest;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

/** A {@link LedgerStore} on the heap. Nothing survives the process. */
final class MemoryLedgerStore implements LedgerStore {

    private final TreeMap<String, Asset> rows = new TreeMap<>(AssetIds.ORDER);
    private final Map<String, List<Asset>> history = new HashMap<>();
    private final Map<String, Checkpoint> checkpoints = new HashMap<>();
    private final Map<String, TreeMap<Long, String>> versions = new HashMap<>();
    private final Map<String, DeliveryMark> marks = new HashMap<>();
    private final ArrayDeque<Runnable> undo = new ArrayDeque<>();
    private long position;

    @Override
    public <T> T atomic(Supplier<T> work) {
        undo.clear();
        try {
            return work.get();
        } catch (RuntimeException | Error failure) {
            while (!undo.isEmpty()) {
                undo.pop().run();
            }
            throw failure;
        } finally {
            undo.clear();
        }
    }

    @Override
    public long nextPosition() {
        undo.push(() -> position--);
        return ++position;
    }

    @Override
    public Asset row(String assetId) {
        return rows.get(assetId);
    }

    @Override
    public void put(Asset row) {
        Asset before = rows.put(row.getAssetId(), row);
        index(before, row);
        undo.push(() -> {
            restore(rows, row.getAssetId(), before);
            index(row, before);
        });
    }

    /** Moves a row's entry in the row_version order of its connection. */
    private void index(Asset from, Asset to) {
        if (from != null && from.getRowVersion() > 0) {
            TreeMap<Long, String> ordered = versions.get(from.getRef().getConnectionId());
            ordered.remove(from.getRowVersion());
            if (ordered.isEmpty()) {
                versions.remove(from.getRef().getConnectionId());
            }
        }
        if (to != null && to.getRowVersion() > 0) {
            versions.computeIfAbsent(to.getRef().getConnectionId(), key -> new TreeMap<>())
                    .put(to.getRowVersion(), to.getAssetId());
        }
    }

    @Override
    public void remember(Asset entry) {
        List<Asset> recorded = history.computeIfAbsent(entry.getAssetId(), key -> new ArrayList<>());
        recorded.add(entry);
        undo.push(() -> recorded.remove(recorded.size() - 1));
    }

    @Override
    public List<Asset> history(String assetId, int offset, int limit) {
        List<Asset> recorded = history.getOrDefault(assetId, List.of());
        List<Asset> page = new ArrayList<>();
        for (int i = recorded.size() - 1 - offset; i >= 0 && page.size() < limit; i--) {
            page.add(recorded.get(i));
        }
        return page;
    }

    @Override
    public int historySize(String assetId) {
        return history.getOrDefault(assetId, List.of()).size();
    }

    @Override
    public String revisionAt(String assetId, long rowVersion) {
        String revision = "";
        for (Asset entry : history.getOrDefault(assetId, List.of())) {
            if (entry.getRowVersion() > 0 && entry.getRowVersion() <= rowVersion) {
                revision = entry.getRevisionId();
            }
        }
        return revision;
    }

    @Override
    public Checkpoint checkpoint(String connectionId) {
        return checkpoints.get(connectionId);
    }

    @Override
    public void putCheckpoint(Checkpoint checkpoint) {
        Checkpoint before = checkpoints.put(checkpoint.getConnectionId(), checkpoint);
        undo.push(() -> restore(checkpoints, checkpoint.getConnectionId(), before));
    }

    private static <V> void restore(Map<String, V> map, String key, V before) {
        if (before == null) {
            map.remove(key);
        } else {
            map.put(key, before);
        }
    }

    @Override
    public List<Asset> after(String assetId, ListAssetsRequest filter, int limit) {
        List<Asset> page = new ArrayList<>();
        for (Asset row : rows.tailMap(assetId, false).values()) {
            if (page.size() == limit) {
                break;
            }
            page.add(row);
        }
        return page;
    }

    @Override
    public List<Asset> dependents(EntityRef parent) {
        List<Asset> found = new ArrayList<>();
        for (Asset row : rows.values()) {
            if (live(row) && dependsOn(row, parent)) {
                found.add(row);
            }
        }
        return found;
    }

    @Override
    public List<Asset> unseen(String connectionId, Set<String> kinds, Optional<EntityRef> scope,
            long beginPosition) {
        List<Asset> found = new ArrayList<>();
        for (Asset row : rows.values()) {
            boolean inScope = scope.isPresent()
                    ? row.hasScope() && row.getScope().equals(scope.get())
                    : !row.hasScope();
            if (live(row) && inScope && !row.hasLineage()
                    && row.getRef().getConnectionId().equals(connectionId)
                    && kinds.contains(row.getRef().getKind())
                    && row.getSeenPosition() < beginPosition) {
                found.add(row);
            }
        }
        return found;
    }

    @Override
    public List<Asset> stale(String controlId, String connectionId, int limit) {
        List<Asset> found = new ArrayList<>();
        for (Asset row : rows.values()) {
            if (found.size() == limit) {
                break;
            }
            if (live(row) && row.hasAccess()
                    && (connectionId.isEmpty() || row.getRef().getConnectionId().equals(connectionId))
                    && isStale(row, controlId)) {
                found.add(row);
            }
        }
        return found;
    }

    @Override
    public List<Versioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        List<Versioned> page = new ArrayList<>();
        TreeMap<Long, String> ordered = versions.get(connectionId);
        if (ordered == null) {
            return page;
        }
        for (Map.Entry<Long, String> entry : ordered.tailMap(rowVersion, false).entrySet()) {
            if (page.size() == limit) {
                break;
            }
            Asset row = rows.get(entry.getValue());
            page.add(new Versioned(entry.getKey(),
                    kinds.isEmpty() || kinds.contains(row.getRef().getKind()) ? row : null));
        }
        return page;
    }

    @Override
    public DeliveryMark deliveryMark(String bindingId, String connectionId) {
        return marks.get(markKey(bindingId, connectionId));
    }

    @Override
    public void putDeliveryMark(String bindingId, String connectionId, DeliveryMark mark) {
        String key = markKey(bindingId, connectionId);
        DeliveryMark before = marks.put(key, mark);
        undo.push(() -> restore(marks, key, before));
    }

    private static String markKey(String bindingId, String connectionId) {
        return bindingId + "\u0000" + connectionId;
    }

    @Override
    public void close() {
    }

    private static boolean live(Asset row) {
        return row.getStatus() != AssetStatus.ASSET_STATUS_DELETED;
    }

    private static boolean dependsOn(Asset row, EntityRef parent) {
        if (row.hasScope() && row.getScope().equals(parent)) {
            return true;
        }
        for (EntityRevision source : row.getLineage().getDerivedFromList()) {
            if (source.getRef().equals(parent)) {
                return true;
            }
        }
        return false;
    }

    private boolean isStale(Asset row, String onlyControl) {
        for (String control : LedgerStore.controls(row.getAccess())) {
            if (!onlyControl.isEmpty() && !onlyControl.equals(control)) {
                continue;
            }
            Asset guard = rows.get(control);
            if (guard != null && guard.getChangePosition() > row.getAccessPosition()) {
                return true;
            }
        }
        return false;
    }
}
