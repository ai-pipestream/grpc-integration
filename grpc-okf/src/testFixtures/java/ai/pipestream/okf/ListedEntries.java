package ai.pipestream.okf;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** {@link BundleEntries} over a list, for tests: every entry is changed and nothing is removed. */
public class ListedEntries implements BundleEntries {

    private final List<CatalogEntry> entries;

    /**
     * Lists entries.
     *
     * @param entries the entries, in any order
     */
    public ListedEntries(Collection<CatalogEntry> entries) {
        List<CatalogEntry> sorted = new ArrayList<>(entries);
        sorted.sort(Comparator.comparing(CatalogEntry::path));
        this.entries = List.copyOf(sorted);
    }

    @Override
    public long count() {
        return entries.size();
    }

    @Override
    public void directories(Visitor<String> visitor) throws IOException {
        Set<String> directories = new LinkedHashSet<>();
        entries.stream().map(entry -> OkfPaths.directory(entry.path())).sorted().forEach(directories::add);
        for (String directory : directories) {
            visitor.accept(directory);
        }
    }

    @Override
    public void listings(String directory, Visitor<Listing> visitor) throws IOException {
        for (CatalogEntry entry : entries) {
            if (OkfPaths.directory(entry.path()).equals(directory)) {
                visitor.accept(Listing.of(entry));
            }
        }
    }

    @Override
    public void entries(Visitor<CatalogEntry> visitor) throws IOException {
        for (CatalogEntry entry : entries) {
            visitor.accept(entry);
        }
    }

    @Override
    public void changed(Visitor<CatalogEntry> visitor) throws IOException {
        entries(visitor);
    }

    @Override
    public void removed(Visitor<String> visitor) throws IOException {
    }
}
