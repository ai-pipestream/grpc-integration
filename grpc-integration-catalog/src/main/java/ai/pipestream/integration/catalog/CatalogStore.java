package ai.pipestream.integration.catalog;

import java.util.Comparator;
import java.util.List;
import java.util.function.Supplier;

/**
 * Where a {@link Catalog} keeps what it holds: tables of byte values under
 * string keys. The catalog calls a store from one thread at a time.
 */
interface CatalogStore extends AutoCloseable {

    /** The order of keys: by Unicode code point, as SQLite orders UTF-8 text. */
    Comparator<String> ORDER = CatalogStore::compare;

    /** One stored value with its key. */
    record Entry(String key, byte[] value) {
    }

    /**
     * Runs {@code work} as one change: everything it stores is kept, or
     * nothing when it throws.
     *
     * @param work the reads and writes of one catalog call
     * @param <T> what the call answers
     * @return what {@code work} returned
     */
    <T> T atomic(Supplier<T> work);

    /**
     * Reads one value.
     *
     * @param table the table
     * @param key the key
     * @return the value, or null when the table holds none
     */
    byte[] get(String table, String key);

    /**
     * Stores a value, replacing the one held.
     *
     * @param table the table
     * @param key the key
     * @param value the value
     */
    void put(String table, String key, byte[] value);

    /**
     * Removes a value; nothing happens when the table holds none.
     *
     * @param table the table
     * @param key the key
     */
    void delete(String table, String key);

    /**
     * Reads the values of a table in key order.
     *
     * @param table the table
     * @param key values after this key; empty starts at the first
     * @param limit the most values to return; fewer means none remain
     * @return the values
     */
    List<Entry> after(String table, String key, int limit);

    /** Releases what the store holds open. */
    @Override
    void close();

    private static int compare(String a, String b) {
        int i = 0;
        int j = 0;
        while (i < a.length() && j < b.length()) {
            int left = a.codePointAt(i);
            int right = b.codePointAt(j);
            if (left != right) {
                return Integer.compare(left, right);
            }
            i += Character.charCount(left);
            j += Character.charCount(right);
        }
        return Integer.compare(a.length() - i, b.length() - j);
    }
}
