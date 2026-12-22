package ai.pipestream.okf;

import java.io.IOException;
import java.util.Objects;

/**
 * The entries of one bundle, handed out one at a time, and what of them the
 * bundle's tree still lacks. Every call reads the same entries. An item is
 * only valid until the visitor it is handed to returns.
 */
public interface BundleEntries {

    /**
     * Takes items one at a time.
     *
     * @param <T> the item
     */
    @FunctionalInterface
    interface Visitor<T> {

        /**
         * Takes one item.
         *
         * @param item the item
         * @throws IOException when it cannot be written
         */
        void accept(T item) throws IOException;
    }

    /**
     * What indexes and the collection page say of an entry.
     *
     * @param path bundle-relative path of its concept file
     * @param title display title
     * @param description one-line description, possibly empty
     * @param targetUri URI of its resource
     * @param kind short type label
     */
    record Listing(String path, String title, String description, String targetUri, String kind) {

        /**
         * Checks that every part is given.
         *
         * @param path bundle-relative path of its concept file
         * @param title display title
         * @param description one-line description, possibly empty
         * @param targetUri URI of its resource
         * @param kind short type label
         */
        public Listing {
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(title, "title");
            Objects.requireNonNull(description, "description");
            Objects.requireNonNull(targetUri, "targetUri");
            Objects.requireNonNull(kind, "kind");
        }

        /**
         * The listing of an entry.
         *
         * @param entry the entry
         * @return its listing
         */
        public static Listing of(CatalogEntry entry) {
            return new Listing(entry.path(), entry.title(), entry.concept().description().orElse(""),
                    entry.targetUri(), entry.kind());
        }
    }

    /**
     * How many entries there are.
     *
     * @return the count
     * @throws IOException when they cannot be read
     */
    long count() throws IOException;

    /**
     * Hands out the first path segment of the entries' directories, once
     * each and in order; empty for entries at the bundle root.
     *
     * @param visitor takes them
     * @throws IOException when they cannot be read or the visitor fails
     */
    void directories(Visitor<String> visitor) throws IOException;

    /**
     * Hands out the listings of the entries under a directory, in path order.
     *
     * @param directory a name {@link #directories} handed out
     * @param visitor takes them
     * @throws IOException when they cannot be read or the visitor fails
     */
    void listings(String directory, Visitor<Listing> visitor) throws IOException;

    /**
     * Hands out every entry, in path order.
     *
     * @param visitor takes them
     * @throws IOException when they cannot be read or the visitor fails
     */
    void entries(Visitor<CatalogEntry> visitor) throws IOException;

    /**
     * Hands out the entries whose file the tree lacks or holds as it was before a change.
     *
     * @param visitor takes them
     * @throws IOException when they cannot be read or the visitor fails
     */
    void changed(Visitor<CatalogEntry> visitor) throws IOException;

    /**
     * Hands out the paths of files the tree may hold and that belong to no entry any more.
     *
     * @param visitor takes them
     * @throws IOException when they cannot be read or the visitor fails
     */
    void removed(Visitor<String> visitor) throws IOException;
}
