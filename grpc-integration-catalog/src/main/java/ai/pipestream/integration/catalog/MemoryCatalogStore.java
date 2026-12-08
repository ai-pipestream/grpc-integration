package ai.pipestream.integration.catalog;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;

/** A {@link CatalogStore} on the heap. Nothing survives the process. */
final class MemoryCatalogStore implements CatalogStore {

    private final Map<String, TreeMap<String, byte[]>> tables = new HashMap<>();
    private final ArrayDeque<Runnable> undo = new ArrayDeque<>();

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
    public byte[] get(String table, String key) {
        byte[] value = table(table).get(key);
        return value == null ? null : value.clone();
    }

    @Override
    public void put(String table, String key, byte[] value) {
        byte[] before = table(table).put(key, value.clone());
        undo.push(() -> restore(table, key, before));
    }

    @Override
    public void delete(String table, String key) {
        byte[] before = table(table).remove(key);
        undo.push(() -> restore(table, key, before));
    }

    @Override
    public List<Entry> after(String table, String key, int limit) {
        List<Entry> page = new ArrayList<>();
        for (Map.Entry<String, byte[]> entry : table(table).tailMap(key, false).entrySet()) {
            if (page.size() == limit) {
                break;
            }
            page.add(new Entry(entry.getKey(), entry.getValue().clone()));
        }
        return page;
    }

    @Override
    public void close() {
    }

    private TreeMap<String, byte[]> table(String table) {
        return tables.computeIfAbsent(table, name -> new TreeMap<>(ORDER));
    }

    private void restore(String table, String key, byte[] before) {
        if (before == null) {
            table(table).remove(key);
        } else {
            table(table).put(key, before);
        }
    }
}
