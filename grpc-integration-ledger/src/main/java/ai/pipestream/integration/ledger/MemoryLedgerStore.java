package ai.pipestream.integration.ledger;

import ai.pipestream.integration.v1.Asset;
import ai.pipestream.integration.v1.AssetStatus;
import ai.pipestream.integration.v1.Checkpoint;
import ai.pipestream.integration.v1.EntityRevision;
import ai.pipestream.integration.v1.ListAssetsRequest;
import ai.pipestream.integration.v1.ScopeCursor;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** A {@link LedgerStore} on the heap. Nothing survives the process. */
final class MemoryLedgerStore implements LedgerStore {

    /** Entries in order under keys; a key with no entry is dropped. */
    private static final class Index<E> {

        private final Map<List<String>, TreeSet<E>> entries = new HashMap<>();
        private final Comparator<E> order;

        Index(Comparator<E> order) {
            this.order = order;
        }

        void add(List<String> key, E entry) {
            entries.computeIfAbsent(key, added -> new TreeSet<>(order)).add(entry);
        }

        void remove(List<String> key, E entry) {
            TreeSet<E> held = entries.get(key);
            held.remove(entry);
            if (held.isEmpty()) {
                entries.remove(key);
            }
        }

        NavigableSet<E> under(List<String> key) {
            TreeSet<E> held = entries.get(key);
            return held == null ? new TreeSet<>(order) : held;
        }
    }

    /**
     * An index entry at a position.
     *
     * @param controlId the entity the row's access names; empty in an index not kept by it
     * @param position the row's seen_position or access_position
     * @param assetId the row key
     */
    private record Placed(String controlId, long position, String assetId) {

        static final Comparator<Placed> ORDER = Comparator.comparing(Placed::controlId, AssetIds.ORDER)
                .thenComparingLong(Placed::position)
                .thenComparing(Placed::assetId, AssetIds.ORDER);
    }

    private final TreeMap<String, Asset> rows = new TreeMap<>(AssetIds.ORDER);
    private final Map<String, List<Asset>> history = new HashMap<>();
    private final Map<String, Checkpoint> checkpoints = new HashMap<>();
    private final Map<String, TreeMap<String, ScopeCursor>> entries = new HashMap<>();
    /** The rows by row_version, under their connection and under the empty key. */
    private final Map<String, TreeMap<Long, String>> versions = new HashMap<>();
    /** The rows by change_position, under their connection. */
    private final Map<String, TreeMap<Long, String>> changes = new HashMap<>();
    private final Index<String> selected = new Index<>(AssetIds.ORDER);
    private final Index<Placed> placed = new Index<>(Placed.ORDER);
    private final TreeMap<Long, LinkedHashMap<String, Cascade>> cascades = new TreeMap<>();
    private final Map<String, Mark> marks = new HashMap<>();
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

    /** Moves a row's entries in the indexes. */
    private void index(Asset from, Asset to) {
        if (from != null) {
            selectors(from).forEach(key -> selected.remove(key, from.getAssetId()));
            places(from, placed::remove);
        }
        if (to != null) {
            selectors(to).forEach(key -> selected.add(key, to.getAssetId()));
            places(to, placed::add);
        }
        if (from != null) {
            for (String key : List.of("", from.getRef().getConnectionId())) {
                unplace(versions, key, from.getRowVersion());
            }
            unplace(changes, from.getRef().getConnectionId(), from.getChangePosition());
        }
        if (to != null) {
            for (String key : List.of("", to.getRef().getConnectionId())) {
                place(versions, key, to.getRowVersion(), to.getAssetId());
            }
            place(changes, to.getRef().getConnectionId(), to.getChangePosition(), to.getAssetId());
        }
    }

    /** Adds a row at a position; a row without one (0) is left out. */
    private static void place(Map<String, TreeMap<Long, String>> index, String key, long position, String assetId) {
        if (position > 0) {
            index.computeIfAbsent(key, added -> new TreeMap<>()).put(position, assetId);
        }
    }

    private static void unplace(Map<String, TreeMap<Long, String>> index, String key, long position) {
        if (position > 0) {
            TreeMap<Long, String> ordered = index.get(key);
            ordered.remove(position);
            if (ordered.isEmpty()) {
                index.remove(key);
            }
        }
    }

    /** The keys a list finds a row under. */
    private static Set<List<String>> selectors(Asset row) {
        String connectionId = row.getRef().getConnectionId();
        Set<List<String>> keys = new HashSet<>();
        keys.add(selector(Selection.By.CONNECTION, List.of(connectionId)));
        keys.add(selector(Selection.By.KIND, List.of(connectionId, row.getRef().getKind())));
        if (row.hasScope()) {
            keys.add(selector(Selection.By.SCOPE, List.of(AssetIds.of(row.getScope()))));
        }
        for (EntityRevision source : row.getLineage().getDerivedFromList()) {
            keys.add(selector(Selection.By.SOURCE, List.of(AssetIds.of(source.getRef()))));
        }
        for (String control : LedgerStore.controls(row.getAccess())) {
            keys.add(selector(Selection.By.CONTROL, List.of(control)));
        }
        return keys;
    }

    private static List<String> selector(Selection.By by, List<String> key) {
        List<String> selector = new ArrayList<>(List.of(by.name()));
        selector.addAll(key);
        return selector;
    }

    /** Hands over where a live row stands among those a reconcile and those a refresh of access looks for. */
    private static void places(Asset row, BiConsumer<List<String>, Placed> each) {
        if (row.getStatus() == AssetStatus.ASSET_STATUS_DELETED) {
            return;
        }
        String id = row.getAssetId();
        String connectionId = row.getRef().getConnectionId();
        if (!row.hasLineage() && row.getSeenPosition() > 0) {
            each.accept(unseenKey(connectionId, row.hasScope() ? AssetIds.of(row.getScope()) : "",
                    row.getRef().getKind()), new Placed("", row.getSeenPosition(), id));
        }
        for (String control : LedgerStore.controls(row.getAccess())) {
            Placed entry = new Placed(control, row.getAccessPosition(), id);
            each.accept(guardedKey(""), entry);
            each.accept(guardedKey(connectionId), entry);
        }
    }

    private static List<String> unseenKey(String connectionId, String scopeId, String kind) {
        return List.of("unseen", connectionId, scopeId, kind);
    }

    private static List<String> guardedKey(String connectionId) {
        return List.of("guarded", connectionId);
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

    @Override
    public List<CheckpointEntry> checkpointEntries(String connectionId, String scopeId, int limit) {
        TreeMap<String, ScopeCursor> held = entriesOf(connectionId);
        return (scopeId == null ? held : held.tailMap(scopeId, false)).entrySet().stream().limit(limit)
                .map(entry -> new CheckpointEntry(entry.getKey(), entry.getValue())).toList();
    }

    @Override
    public ScopeCursor checkpointEntry(String connectionId, String scopeId) {
        return entriesOf(connectionId).get(scopeId);
    }

    @Override
    public void putCheckpointEntry(String connectionId, CheckpointEntry entry) {
        TreeMap<String, ScopeCursor> held = entriesOf(connectionId);
        ScopeCursor before = held.put(entry.scopeId(), entry.cursor());
        undo.push(() -> restore(held, entry.scopeId(), before));
    }

    @Override
    public boolean removeCheckpointEntry(String connectionId, String scopeId) {
        TreeMap<String, ScopeCursor> held = entriesOf(connectionId);
        ScopeCursor before = held.remove(scopeId);
        undo.push(() -> restore(held, scopeId, before));
        return before != null;
    }

    private TreeMap<String, ScopeCursor> entriesOf(String connectionId) {
        return entries.computeIfAbsent(connectionId, key -> new TreeMap<>(AssetIds.ORDER));
    }

    private static <V> void restore(Map<String, V> map, String key, V before) {
        if (before == null) {
            map.remove(key);
        } else {
            map.put(key, before);
        }
    }

    @Override
    public List<Listed> after(String assetId, ListAssetsRequest filter, int limit) {
        Selection selection = Selection.of(filter, assetId);
        if (selection.by() == Selection.By.ALL) {
            return listed(between(rows.navigableKeySet(), selection), limit);
        }
        TreeSet<String> merged = new TreeSet<>(AssetIds.ORDER);
        for (List<String> key : selection.keys()) {
            between(selected.under(selector(selection.by(), key)), selection).stream().limit(limit)
                    .forEach(merged::add);
        }
        return listed(merged, limit);
    }

    private static NavigableSet<String> between(NavigableSet<String> ids, Selection selection) {
        if (selection.to().isEmpty()) {
            return ids.tailSet(selection.from(), false);
        }
        return AssetIds.ORDER.compare(selection.from(), selection.to()) >= 0 ? Collections.emptyNavigableSet()
                : ids.subSet(selection.from(), false, selection.to(), false);
    }

    private List<Listed> listed(NavigableSet<String> ids, int limit) {
        return ids.stream().limit(limit).map(id -> new Listed(id, rows.get(id))).toList();
    }

    @Override
    public List<String> dependents(String parentId, String assetId, int limit) {
        TreeSet<String> merged = new TreeSet<>(AssetIds.ORDER);
        for (Selection.By by : List.of(Selection.By.SCOPE, Selection.By.SOURCE)) {
            selected.under(selector(by, List.of(parentId))).tailSet(assetId, false).stream().limit(limit)
                    .forEach(merged::add);
        }
        return merged.stream().limit(limit).toList();
    }

    @Override
    public List<Seen> unseen(String connectionId, String scopeId, String kind, long seenPosition,
            long beginPosition, int limit) {
        List<Seen> found = new ArrayList<>();
        for (Placed entry : placed.under(unseenKey(connectionId, scopeId, kind))
                .tailSet(new Placed("", seenPosition + 1, ""), true)) {
            if (found.size() == limit || entry.position() >= beginPosition) {
                break;
            }
            found.add(new Seen(entry.assetId(), entry.position()));
        }
        return found;
    }

    @Override
    public List<Asset> guarded(String controlId, String connectionId, long position, int limit) {
        List<Asset> found = new ArrayList<>();
        for (Placed entry : placed.under(guardedKey(connectionId)).tailSet(new Placed(controlId, 0, ""), true)) {
            if (found.size() == limit || !entry.controlId().equals(controlId) || entry.position() >= position) {
                break;
            }
            found.add(rows.get(entry.assetId()));
        }
        return found;
    }

    @Override
    public String nextControl(String connectionId, String controlId) {
        Placed next = placed.under(guardedKey(connectionId)).higher(new Placed(controlId, Long.MAX_VALUE, ""));
        return next == null ? null : next.controlId();
    }

    @Override
    public void putCascade(Cascade cascade) {
        LinkedHashMap<String, Cascade> entries =
                cascades.computeIfAbsent(cascade.position(), key -> new LinkedHashMap<>());
        Cascade before = entries.put(cascade.parentId(), cascade);
        undo.push(() -> keep(before, cascade));
    }

    @Override
    public void removeCascade(Cascade cascade) {
        Cascade before = cascades.get(cascade.position()).get(cascade.parentId());
        keep(null, cascade);
        undo.push(() -> keep(before, cascade));
    }

    /** Makes {@code entry} the one held in the place of {@code replaced}; null holds none there. */
    private void keep(Cascade entry, Cascade replaced) {
        LinkedHashMap<String, Cascade> entries =
                cascades.computeIfAbsent(replaced.position(), key -> new LinkedHashMap<>());
        restore(entries, replaced.parentId(), entry);
        if (entries.isEmpty()) {
            cascades.remove(replaced.position());
        }
    }

    @Override
    public Cascade cascade(long position) {
        LinkedHashMap<String, Cascade> entries = cascades.get(position);
        return entries == null ? null : entries.lastEntry().getValue();
    }

    @Override
    public List<Cascade> cascades(String parentId) {
        List<Cascade> found = new ArrayList<>();
        for (Map<String, Cascade> entries : cascades.values()) {
            Cascade entry = entries.get(parentId);
            if (entry != null) {
                found.add(entry);
            }
        }
        return found;
    }

    @Override
    public SortedMap<Long, String> cascades() {
        SortedMap<Long, String> found = new TreeMap<>();
        cascades.forEach((position, entries) -> found.put(position, entries.lastEntry().getValue().connectionId()));
        return found;
    }

    @Override
    public List<Positioned> versions(String connectionId, long rowVersion, Set<String> kinds, int limit) {
        return positioned(versions.get(connectionId), rowVersion, limit,
                row -> kinds.isEmpty() || kinds.contains(row.getRef().getKind()));
    }

    @Override
    public List<Positioned> changes(String connectionId, long changePosition, Set<String> kinds, int limit) {
        return positioned(changes.get(connectionId), changePosition, limit, row -> !row.hasLineage()
                && row.getStatus() != AssetStatus.ASSET_STATUS_DELETED
                && (kinds.isEmpty() || kinds.contains(row.getRef().getKind())));
    }

    private List<Positioned> positioned(TreeMap<Long, String> ordered, long after, int limit, Predicate<Asset> asked) {
        List<Positioned> page = new ArrayList<>();
        if (ordered == null) {
            return page;
        }
        for (Map.Entry<Long, String> entry : ordered.tailMap(after, false).entrySet()) {
            if (page.size() == limit) {
                break;
            }
            Asset row = rows.get(entry.getValue());
            page.add(new Positioned(entry.getKey(), asked.test(row) ? row : null));
        }
        return page;
    }

    @Override
    public Mark mark(String reader, String connectionId) {
        return marks.get(markKey(reader, connectionId));
    }

    @Override
    public void putMark(String reader, String connectionId, Mark mark) {
        String key = markKey(reader, connectionId);
        Mark before = marks.put(key, mark);
        undo.push(() -> restore(marks, key, before));
    }

    private static String markKey(String reader, String connectionId) {
        return reader + "\u0000" + connectionId;
    }

    @Override
    public void close() {
    }
}
